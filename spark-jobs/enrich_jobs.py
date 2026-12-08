"""Làm giàu tin bằng thư viện Web Mining: silver.job_postings → silver.job_skills, silver.job_benefits.

Từ 06/12/2026 WM gỡ các image batch (skill-extractor, benefit-extractor, absa-scorer – WM PR #9) và lấy Tinix làm dữ
liệu chính. Contract silver.job_skills / job_benefits 0.2.0 chuyển bên ghi sang BD: job này chạy bộ trích của WM
**nguyên trạng**, ghim commit (WM_LIB_REF trong deploy/mining/images.env, chép vào image spark-jobs ở /opt/wm):
  - kỹ năng: service.skills.SkillCatalog – từ điển alias ie/resources/skill_alias.csv (cùng bộ WM dùng trên Tinix);
  - đãi ngộ: ie.dai_ngo_rules.predict trên từng câu của trường quyền lợi, tách câu như WM (tinix.common.unflatten
    → annotation.sample_skill_batch.split_sentences, bỏ câu cụt bằng annotation.sample_dai_ngo_batch.is_fragment).
BD không sửa luật hay từ điển; phần của BD là chạy chúng phân tán trên cả kho tin (Spark mapInPandas, Arrow) và ghi
Iceberg đúng contract.

Vì sao mapInPandas chứ không phải UDF từng dòng: bộ trích là Python thuần (regex trên từ điển ~440 alias), dựng
matcher tốn thời gian → mỗi tiến trình Python dựng MỘT lần (cache cấp module, như broadcast) rồi chạy trên cả lô
Arrow; một dòng vào sinh nhiều dòng ra (explode) nên dùng mapInPandas thay vì pandas_udf (1 vào – 1 ra).

    bash deploy/spark/submit.sh enrich_jobs                       # toàn bộ tin (thay hết bảng)
    bash deploy/spark/submit.sh enrich_jobs --changed-since 2026-12-07T00:00:00+00:00   # tin đổi từ mốc đó
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
import uuid
from collections.abc import Callable, Iterator

CATALOG = "lake"
SOURCE_TABLE = f"{CATALOG}.silver.job_postings"
SKILLS = f"{CATALOG}.silver.job_skills"
BENEFITS = f"{CATALOG}.silver.job_benefits"
SKILL_FIELDS = (
    "description",
    "requirements",
)  # contract job_skills.field: description | requirements | skill_tags
SKILLS_SCHEMA = (
    "job_uid string, skill_id string, surface_form string, field string, span_start int, span_end int, "
    "confidence double, extractor_version string, run_id string"
)
BENEFITS_SCHEMA = (
    "job_uid string, benefit_group string, field string, sentence_index int, sentence_text string, "
    "confidence double, extractor_version string, run_id string"
)

log = logging.getLogger("enrich_jobs")


def wm_ref() -> str:
    """Commit thư viện WM trong image (build/wm-lib/.ref do deploy/lib.sh ghi) – 7 ký tự, ghi vào extractor_version."""
    try:
        with open(
            os.environ.get("JOBLENS_WM_LIB_DIR", "/opt/wm") + "/.ref", encoding="utf-8"
        ) as f:
            return f.read().strip()[:7]
    except OSError:
        return "unknown"


# ---------- hàm thuần (kiểm thử được không cần Spark, không cần mã WM) ----------


def skill_rows(
    job_uid: str, fields: dict, extract: Callable, version: str, run_id: str
) -> list[dict]:
    """Kỹ năng của một tin. extract(text) → [(start, end, surface, skill)] với skill có .skill_id (SkillCatalog).
    Span tính trên đúng văn bản của silver (không biến đổi trước) nên app tô sáng được."""
    out, seen = [], set()
    for field in SKILL_FIELDS:
        text = fields.get(field)
        if not isinstance(text, str) or not text:
            continue
        for start, end, surface, skill in extract(text):
            key = (skill.skill_id, field, start)
            if key in seen:
                continue
            seen.add(key)
            out.append(
                {
                    "job_uid": job_uid, "skill_id": skill.skill_id, "surface_form": surface, "field": field,
                    "span_start": int(start), "span_end": int(end), "confidence": 1.0,
                    "extractor_version": version, "run_id": run_id,
                }
            )  # fmt: skip
    for tag in fields.get("skill_tags") or []:
        for _start, _end, surface, skill in extract(str(tag)):
            key = (skill.skill_id, "skill_tags", 0)
            if key not in seen:
                seen.add(key)
                out.append(
                    {
                        "job_uid": job_uid, "skill_id": skill.skill_id, "surface_form": surface,
                        "field": "skill_tags", "span_start": 0, "span_end": len(str(tag)), "confidence": 1.0,
                        "extractor_version": version, "run_id": run_id,
                    }
                )  # fmt: skip
    return out


def benefit_rows(
    job_uid: str,
    text,
    sentences: Callable,
    predict: Callable,
    mask: Callable,
    version: str,
    run_id: str,
) -> list[dict]:
    """Nhóm đãi ngộ theo câu của trường benefits. sentence_index = thứ tự câu (sau khi bỏ câu cụt)."""
    if not isinstance(text, str) or not text.strip():
        return []
    out = []
    for i, sent in enumerate(sentences(text)):
        masked = mask(sent)
        for group in sorted(predict(masked)):
            out.append(
                {
                    "job_uid": job_uid, "benefit_group": group, "field": "benefits", "sentence_index": i,
                    "sentence_text": masked, "confidence": 1.0, "extractor_version": version, "run_id": run_id,
                }
            )  # fmt: skip
    return out


# ---------- thư viện WM (chỉ có trong image spark-jobs, PYTHONPATH /opt/wm) ----------

_WM: dict = {}


def wm_library() -> dict:
    """Nạp bộ trích của WM một lần mỗi tiến trình Python (worker của Spark) – tương đương broadcast từ điển."""
    if not _WM:
        from annotation.sample_dai_ngo_batch import is_fragment
        from annotation.sample_skill_batch import mask_pii, split_sentences
        from ie.dai_ngo_rules import predict
        from service.skills import SkillCatalog
        from tinix.common import unflatten

        catalog = SkillCatalog()
        _WM.update(
            extract=catalog.extract,
            sentences=lambda t: [
                s for s in split_sentences(unflatten(t)) if not is_fragment(s)
            ],
            predict=predict,
            mask=mask_pii,
        )
    return _WM


def _skills_partition(version: str, run_id: str) -> Callable[[Iterator], Iterator]:
    def run(batches: Iterator) -> Iterator:
        import pandas as pd

        wm = wm_library()
        for pdf in batches:
            rows = []
            for r in pdf.to_dict("records"):
                tags = r.get("skill_tags")
                r["skill_tags"] = list(tags) if tags is not None else []
                rows += skill_rows(r["job_uid"], r, wm["extract"], version, run_id)
            yield pd.DataFrame(
                rows, columns=[c.split()[0] for c in SKILLS_SCHEMA.split(", ")]
            )

    return run


def _benefits_partition(version: str, run_id: str) -> Callable[[Iterator], Iterator]:
    def run(batches: Iterator) -> Iterator:
        import pandas as pd

        wm = wm_library()
        for pdf in batches:
            rows = []
            for uid, text in zip(pdf["job_uid"], pdf["benefits"], strict=True):
                rows += benefit_rows(
                    uid,
                    text,
                    wm["sentences"],
                    wm["predict"],
                    wm["mask"],
                    version,
                    run_id,
                )
            yield pd.DataFrame(
                rows, columns=[c.split()[0] for c in BENEFITS_SCHEMA.split(", ")]
            )

    return run


def write(spark, df, table: str, replace_all: bool) -> None:
    """Toàn bộ: thay cả bảng trong một snapshot (overwrite). Còn lại (tăng dần, hoặc chỉ vài nguồn --sources): xóa dòng
    của các tin vừa xử lý rồi ghi thêm (hai snapshot – người đọc giữa hai bước có thể thấy tin thiếu dòng trong vài
    giây; chấp nhận cho job theo lô). Trước 2026-12-08, --sources tinix không kèm --changed-since thay cả bảng và
    xóa mất kỹ năng của nguồn khác."""
    from pyspark.sql import functions as F

    if replace_all:
        df.writeTo(table).overwrite(F.lit(True))
        return
    spark.sql(
        f"DELETE FROM {table} WHERE job_uid IN (SELECT job_uid FROM enrich_changed)"
    )
    df.writeTo(table).append()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        description="Kỹ năng và đãi ngộ của tin bằng thư viện Web Mining"
    )
    p.add_argument(
        "--changed-since",
        default="",
        help="ISO 8601; rỗng = mọi tin (thay toàn bộ bảng)",
    )
    p.add_argument(
        "--sources",
        default="",
        help="ví dụ tinix,topcv; rỗng = mọi nguồn trừ synthetic. Có --sources thì chỉ thay dòng của các tin đó",
    )
    p.add_argument(
        "--partitions",
        type=int,
        default=0,
        help="số phần chia việc (0 = 4 × số lõi Spark)",
    )
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    from pyspark.sql import functions as F

    import bronze_jobs
    import mining_tables

    spark = bronze_jobs.build_session("enrich-jobs")
    mining_tables.ensure(spark)
    version = f"wm-dict-rules@{wm_ref()}"
    run_id = (
        os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"
    )

    jobs = spark.table(SOURCE_TABLE).select(
        "job_uid",
        "source",
        "updated_ts",
        "description",
        "requirements",
        "benefits",
        "skill_tags",
    )
    if args.sources:
        jobs = jobs.filter(
            F.col("source").isin(
                [s.strip() for s in args.sources.split(",") if s.strip()]
            )
        )
    else:
        jobs = jobs.filter(F.col("source") != "synthetic")
    changed = bool(args.changed_since)
    if changed:
        jobs = jobs.filter(
            F.col("updated_ts") >= F.to_timestamp(F.lit(args.changed_since))
        )
    n_parts = args.partitions or 4 * spark.sparkContext.defaultParallelism
    # chia đều theo job_uid (băm) để các worker Python có lượng việc như nhau; giữ trên đĩa vì đọc hai lần (kỹ năng,
    # đãi ngộ) mà toàn bộ mô tả Tinix không vừa RAM executor
    from pyspark import StorageLevel

    jobs = jobs.repartition(n_parts, "job_uid").persist(StorageLevel.DISK_ONLY)
    n_jobs = jobs.count()
    log.info(
        "%s tin cần xử lý (%s phần, %s), thư viện WM @ %s",
        n_jobs,
        n_parts,
        "tăng dần" if changed else "toàn bộ",
        wm_ref(),
    )
    replace_all = not changed and not args.sources
    if not replace_all:
        jobs.select("job_uid").createOrReplaceTempView("enrich_changed")
    if n_jobs == 0:
        log.info("không có tin mới – không ghi gì")
        return

    t0 = time.monotonic()
    skills = jobs.select("job_uid", *SKILL_FIELDS, "skill_tags").mapInPandas(
        _skills_partition(version, run_id), SKILLS_SCHEMA
    )
    write(spark, skills, SKILLS, replace_all)
    t1 = time.monotonic()
    benefits = jobs.select("job_uid", "benefits").mapInPandas(
        _benefits_partition(version, run_id), BENEFITS_SCHEMA
    )
    write(spark, benefits, BENEFITS, replace_all)
    t2 = time.monotonic()

    def count(table: str) -> tuple[int, int]:
        r = spark.sql(
            f"SELECT count(*), count(DISTINCT job_uid) FROM {table} WHERE run_id = '{run_id}'"
        ).first()
        return int(r[0]), int(r[1])

    s_rows, s_jobs = count(SKILLS)
    b_rows, b_jobs = count(BENEFITS)
    log.info(
        "kỹ năng: %s dòng, %s/%s tin có ≥1 kỹ năng, %.0f s (%.0f tin/s); đãi ngộ: %s dòng, %s tin có ≥1 nhóm, %.0f s",
        s_rows, s_jobs, n_jobs, t1 - t0, n_jobs / max(t1 - t0, 1e-9), b_rows, b_jobs, t2 - t1,
    )  # fmt: skip
    jobs.unpersist()


if __name__ == "__main__":
    sys.exit(main())
