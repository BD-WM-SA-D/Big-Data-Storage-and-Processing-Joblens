"""Bỏ trùng tin theo luật của Web Mining: silver.job_postings → silver.job_dedup (contract joblens 0.2.0).

Báo cáo WM đếm Tinix sau làm sạch: 606.878 → 451.940 tin. Hai bước bỏ trùng trong `tinix/clean.py` của WM:
  bước 2 – trùng y hệt: cùng tiêu đề + công ty + mô tả (chữ thường, sau chuẩn hóa NFC + khoảng trắng) – giữ một tin;
  bước 3 – trùng mẫu: cùng mô tả + yêu cầu, mô tả ≥ 100 ký tự – giữ tin năm mới nhất.
Job này áp **đúng hai bước đó** trên cả kho tin, dùng hàm chuẩn hóa `nfc`/`low` của WM ở commit ghim (WM_LIB_REF,
chép vào image ở /opt/wm) – BD không tự đặt luật (ADR 0001 D5); đổi luật là việc của WM rồi đổi commit ở đây.
Bước 4 của WM (bỏ 93 tin quá ngắn) là lọc chất lượng, không phải trùng – không áp.

Phần của BD là chạy luật phân tán:
  - mapInPandas: chuẩn hóa văn bản bằng hàm WM rồi băm (SHA-1) khóa trùng – chỉ 40 ký tự đi qua shuffle thay vì cả
    mô tả;
  - Window theo khóa băm: đại diện của nhóm trùng y hệt, rồi của nhóm trùng mẫu trong số đại diện còn lại;
  - MERGE vào Iceberg: chỉ ghi dòng đổi nhóm (lần chạy lại không đổi gì thì không ghi gì).

Khác WM (ghi trong dedup_version và docs): WM giữ tin đứng trước trong file khi trùng y hệt; ở đây giữ tin
`source_job_id` nhỏ nhất (thứ tự file không còn sau khi qua Kafka/Iceberg) – số tin bị bỏ không đổi, đại diện có thể
khác. Văn bản silver đã che SĐT/email khi nạp (WM bỏ trùng trước khi che) nên vài tin chỉ khác nhau ở SĐT bị gộp thêm.

    bash deploy/spark/submit.sh dedup_jobs          # bỏ qua nếu silver không đổi từ lần trước
    bash deploy/spark/submit.sh dedup_jobs --full   # chạy lại dù silver không đổi
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import os
import sys
import uuid
from collections.abc import Iterator

CATALOG = "lake"
SOURCE_TABLE = f"{CATALOG}.silver.job_postings"
DEDUP = f"{CATALOG}.silver.job_dedup"
RULE_SOURCES = ("tinix",)  # luật của WM viết cho Tinix; nguồn khác mỗi tin một nhóm
MIN_TEMPLATE_CHARS = 100  # WM: trùng mẫu chỉ xét khi mô tả ≥ 100 ký tự
# mốc updated_ts lớn nhất của silver lần chạy trước (thuộc tính bảng job_dedup) – silver không đổi thì bỏ qua cả job
SOURCE_MARK_PROP = "joblens.dedup.silver_mark"
KEYS_SCHEMA = "job_uid string, source string, year int, order_key long, full_key string, tpl_key string"

log = logging.getLogger("dedup_jobs")


def wm_ref() -> str:
    """Commit thư viện WM trong image (build/wm-lib/.ref) – 7 ký tự."""
    try:
        with open(
            os.environ.get("JOBLENS_WM_LIB_DIR", "/opt/wm") + "/.ref", encoding="utf-8"
        ) as f:
            return f.read().strip()[:7]
    except OSError:
        return "unknown"


# ---------- hàm thuần (kiểm thử được không cần Spark) ----------


def _sha1(s: str) -> str:
    return hashlib.sha1(s.encode("utf-8")).hexdigest()


def wm_keys(pdf, nfc, low):
    """Khóa trùng của WM cho một lô pandas: full = tiêu đề|công ty|mô tả, tpl = mô tả|yêu cầu (None nếu mô tả < 100
    ký tự). nfc/low là hàm của WM (tinix.clean) – truyền vào để kiểm thử được khi không có mã WM."""
    import pandas as pd

    title, company, desc, req = (
        nfc(pdf[c]) for c in ("title", "company_name", "description", "requirements")
    )
    full = low(title) + "|" + low(company) + "|" + low(desc)
    tpl = low(desc) + "|" + low(req)
    long_enough = desc.str.len() >= MIN_TEMPLATE_CHARS
    # dựng tay thay cho .where(..., None): pandas đổi None thành NaN, sang Spark thành chuỗi "nan" – mọi mô tả ngắn
    # sẽ rơi chung một nhóm trùng mẫu (lỗi bắt được bằng kiểm thử)
    tpl_hash = [
        _sha1(t) if ok else None for t, ok in zip(tpl, long_enough, strict=True)
    ]
    return full.map(_sha1), pd.Series(tpl_hash, index=pdf.index, dtype=object)


def order_key(source_job_id: str) -> int:
    """Thứ tự giữ tin khi trùng y hệt: id số của Tinix (nhỏ hơn đứng trước); id không phải số xếp sau cùng."""
    try:
        return int(source_job_id)
    except (TypeError, ValueError):
        return sys.maxsize


# ---------- Spark ----------


def _keys_partition(batches: Iterator) -> Iterator:
    import pandas as pd

    from tinix.clean import low, nfc  # luật của WM, commit ghim

    for pdf in batches:
        full, tpl = wm_keys(pdf, nfc, low)
        yield pd.DataFrame(
            {
                "job_uid": pdf["job_uid"],
                "source": pdf["source"],
                "year": pdf["year"].astype("int32"),
                "order_key": pdf["source_job_id"].map(order_key).astype("int64"),
                # dtype object giữ None là None: pandas 3 tự suy ra kiểu chuỗi và đổi None thành NaN
                "full_key": pd.Series(full, dtype=object),
                "tpl_key": pd.Series(tpl, dtype=object),
            }
        )


def dedup_groups(keys):
    """(job_uid, source, year, order_key, full_key, tpl_key) → (job_uid, dup_group_id, score).

    Theo đúng thứ tự của WM: bước 2 trên mọi tin Tinix, bước 3 trên các tin còn lại sau bước 2. Nhóm cuối của một tin
    = đại diện bước 3 của đại diện bước 2 của nó."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    rule = keys.filter(F.col("source").isin(*RULE_SOURCES))
    # bước 2: đại diện của nhóm trùng y hệt = tin order_key nhỏ nhất
    rule = rule.withColumn(
        "exact_rep",
        F.first("job_uid").over(
            Window.partitionBy("full_key").orderBy("order_key", "job_uid")
        ),
    )
    survivor = F.col("job_uid") == F.col("exact_rep")
    # bước 3 chỉ trên tin còn lại sau bước 2. Khóa cửa sổ: tpl_key của tin còn lại; tin bị bỏ ở bước 2 hoặc mô tả ngắn
    # nhận khóa riêng (job_uid) để không dồn hàng trăm nghìn dòng vào một phân vùng null
    rule = rule.withColumn(
        "tpl_part",
        F.coalesce(F.when(survivor, F.col("tpl_key")), F.col("job_uid")),
    )
    rule = rule.withColumn(
        "own_group",
        F.when(
            survivor,
            F.first("job_uid").over(
                Window.partitionBy("tpl_part").orderBy(
                    F.desc("year"), "order_key", "job_uid"
                )
            ),
        ),
    )
    # nhóm cuối = nhóm của đại diện bước 2. Lấy qua cửa sổ theo exact_rep thay vì tự join – join một DataFrame với
    # chính nó dễ bị Spark gán nhầm cột cùng gốc (lỗi đã gặp khi viết job này)
    ruled = rule.select(
        "job_uid",
        F.max("own_group").over(Window.partitionBy("exact_rep")).alias("dup_group_id"),
    )
    others = keys.filter(~F.col("source").isin(*RULE_SOURCES)).select(
        "job_uid", F.col("job_uid").alias("dup_group_id")
    )
    out = ruled.unionByName(others)
    return out.withColumn(
        "score",
        F.when(F.col("job_uid") == F.col("dup_group_id"), F.lit(None)).otherwise(
            F.lit(1.0)
        ),
    )


MERGE_SQL = """
MERGE INTO {table} t
USING dedup_new s
ON t.job_uid = s.job_uid
WHEN MATCHED AND NOT (t.dup_group_id <=> s.dup_group_id AND t.score <=> s.score
                      AND t.dedup_version <=> s.dedup_version) THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
WHEN NOT MATCHED BY SOURCE THEN DELETE
"""


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        description="Bỏ trùng tin theo luật tinix/clean.py của Web Mining"
    )
    p.add_argument(
        "--full",
        action="store_true",
        help="chạy lại cả khi silver không đổi từ lần trước (ví dụ sau khi đổi WM_LIB_REF)",
    )
    p.add_argument(
        "--partitions",
        type=int,
        default=0,
        help="số phần chia việc chuẩn hóa văn bản (0 = 4 × số lõi Spark)",
    )
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    from pyspark import StorageLevel
    from pyspark.sql import functions as F

    import bronze_jobs
    import mining_tables

    spark = bronze_jobs.build_session("dedup-jobs")
    mining_tables.ensure(spark)
    version = f"wm-tinix-clean@{wm_ref()}"
    run_id = (
        os.environ.get("AIRFLOW_CTX_DAG_RUN_ID") or f"manual-{uuid.uuid4().hex[:8]}"
    )
    n_parts = args.partitions or 4 * spark.sparkContext.defaultParallelism

    # Luật bỏ trùng là toàn cục (một tin mới có thể đổi đại diện của cả nhóm) nên tính lại trên cả kho; chỉ chạy khi
    # silver có tin đổi từ lần trước hoặc commit luật WM đổi – DAG chạy mỗi giờ phần lớn sẽ bỏ qua ở đây.
    props = {
        r["key"]: r["value"] for r in spark.sql(f"SHOW TBLPROPERTIES {DEDUP}").collect()
    }
    silver_mark = spark.table(SOURCE_TABLE).agg(F.max("updated_ts")).first()[0]
    mark_now = f"{silver_mark.isoformat() if silver_mark else 'empty'}|{version}"
    if not args.full and props.get(SOURCE_MARK_PROP) == mark_now:
        log.info("silver không đổi từ lần trước (%s) – bỏ qua", mark_now)
        return

    jobs = spark.table(SOURCE_TABLE).select(
        "job_uid",
        "source",
        "source_job_id",
        F.year(F.coalesce(F.col("posted_date"), F.to_date("first_seen_ts"))).alias(
            "year"
        ),
        "title",
        "company_name",
        "description",
        "requirements",
    )
    # chỉ băm văn bản cho nguồn áp luật; nguồn khác đi thẳng (mỗi tin một nhóm)
    rule_jobs = jobs.filter(F.col("source").isin(*RULE_SOURCES)).repartition(
        n_parts, "job_uid"
    )
    keys = rule_jobs.mapInPandas(_keys_partition, KEYS_SCHEMA).unionByName(
        jobs.filter(~F.col("source").isin(*RULE_SOURCES)).select(
            "job_uid",
            "source",
            F.col("year").cast("int").alias("year"),
            F.lit(0).cast("long").alias("order_key"),
            F.lit(None).cast("string").alias("full_key"),
            F.lit(None).cast("string").alias("tpl_key"),
        )
    )
    keys = keys.persist(StorageLevel.DISK_ONLY)

    groups = (
        dedup_groups(keys)
        .withColumn("dedup_version", F.lit(version))
        .withColumn("run_id", F.lit(run_id))
        .select("job_uid", "dup_group_id", "score", "dedup_version", "run_id")
        .persist(StorageLevel.DISK_ONLY)
    )
    groups.createOrReplaceTempView("dedup_new")
    spark.sql(MERGE_SQL.format(table=DEDUP))
    spark.sql(
        f"ALTER TABLE {DEDUP} SET TBLPROPERTIES ('{SOURCE_MARK_PROP}' = '{mark_now}')"
    )

    # thống kê theo từng bước của WM để so với clean_report.json / báo cáo WM (mục 2.3)
    r = (
        keys.filter(F.col("source").isin(*RULE_SOURCES))
        .agg(
            F.count("*").alias("n"),
            F.countDistinct("full_key").alias("after_exact"),
        )
        .first()
    )
    by_year = (
        groups.join(keys.select("job_uid", "source", "year"), "job_uid")
        .filter(F.col("source").isin(*RULE_SOURCES))
        .groupBy("year")
        .agg(
            F.count("*").alias("rows"),
            F.sum(
                F.when(F.col("job_uid") == F.col("dup_group_id"), 1).otherwise(0)
            ).alias("unique"),
        )
        .orderBy("year")
        .collect()
    )
    unique = sum(int(row["unique"]) for row in by_year)
    log.info(
        "%s – Tinix %s tin; bỏ trùng y hệt %s → còn %s; bỏ trùng mẫu %s → còn %s tin đại diện",
        version, r["n"], r["n"] - r["after_exact"], r["after_exact"], r["after_exact"] - unique, unique,
    )  # fmt: skip
    log.info(
        "theo năm (tin / đại diện): %s",
        ", ".join(f"{row['year']}: {row['rows']}/{row['unique']}" for row in by_year),
    )
    groups.unpersist()
    keys.unpersist()


if __name__ == "__main__":
    sys.exit(main())
