"""Bảng silver chứa kết quả mô hình Web Mining – Big Data tạo bảng rỗng đúng contract (ADR 0001 D3, issue #2).

Bên ghi theo contract: job_skills, job_benefits (0.2.0) do Spark job enrich_jobs của repo này ghi bằng thư viện WM ghim
commit (WM gỡ image batch 06/12/2026 – docs/adr/0002-tinix-du-lieu-chinh.md); job_dedup (0.2.0) do dedup_jobs ghi theo
luật bỏ trùng tinix/clean.py của WM; review_aspects vẫn là bảng của WM – repo này không ghi dòng nào (quy tắc 2), chỉ
tạo để dbt có nguồn đọc.
Cột, kiểu, partition theo contract ở joblens/schemas/tables/silver/ (tests/test_mining_tables.py so khớp).

Gọi từ bronze_reviews.py (mỗi lượt DAG); chạy riêng:  bash deploy/spark/submit.sh mining_tables
"""

from __future__ import annotations

import logging

CATALOG = "lake"

_PROPS = """TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'comment' = '{comment}'
)"""

TABLES: dict[str, tuple[str, str, str]] = {
    # tên bảng: (cột, partition, chú thích)
    "silver.job_skills": (
        """job_uid STRING NOT NULL, skill_id STRING NOT NULL, surface_form STRING NOT NULL, field STRING NOT NULL,
    span_start INT NOT NULL, span_end INT NOT NULL, confidence DOUBLE NOT NULL, extractor_version STRING NOT NULL,
    run_id STRING NOT NULL""",
        "bucket(16, job_uid)",
        "Kỹ năng trích từ tin – enrich_jobs (BD, thư viện WM) ghi; contract joblens silver.job_skills 0.2.0",
    ),
    "silver.job_benefits": (
        """job_uid STRING NOT NULL, benefit_group STRING NOT NULL, field STRING NOT NULL, sentence_index INT NOT NULL,
    sentence_text STRING NOT NULL, confidence DOUBLE NOT NULL, extractor_version STRING NOT NULL,
    run_id STRING NOT NULL""",
        "bucket(16, job_uid)",
        "Nhóm đãi ngộ từng câu của tin – enrich_jobs (BD, luật WM) ghi; contract joblens silver.job_benefits 0.2.0",
    ),
    # contract 0.2.0: dedup_jobs (BD) ghi theo luật tinix/clean.py của WM ghim commit
    "silver.job_dedup": (
        """job_uid STRING NOT NULL, dup_group_id STRING NOT NULL, score DOUBLE, dedup_version STRING NOT NULL,
    run_id STRING NOT NULL""",
        "bucket(16, job_uid)",
        "Nhóm tin trùng – dedup_jobs (BD, luật tinix/clean.py của WM) ghi; contract joblens silver.job_dedup 0.2.0",
    ),
    "silver.review_aspects": (
        """review_uid STRING NOT NULL, company_key STRING NOT NULL, review_date DATE NOT NULL,
    sentence_index INT NOT NULL, sentence_text STRING, aspect STRING NOT NULL, polarity STRING NOT NULL,
    confidence DOUBLE NOT NULL, model_version STRING NOT NULL, run_id STRING NOT NULL""",
        "months(review_date)",
        "Khía cạnh và cảm xúc trong review – image absa-scorer (WM) ghi; contract joblens silver.review_aspects 0.2.0",
    ),
}

log = logging.getLogger("mining_tables")


def ddl(name: str) -> str:
    cols, part, comment = TABLES[name]
    return (
        f"CREATE TABLE IF NOT EXISTS {CATALOG}.{name} (\n    {cols}\n)\nUSING iceberg\n"
        f"PARTITIONED BY ({part})\n{_PROPS.format(comment=comment)}"
    )


def ensure(spark) -> list[str]:
    """Tạo các bảng chưa có; trả về tên bảng vừa tạo. Bảng đã có thì không đụng tới (không ALTER, không ghi)."""
    created = []
    for name in TABLES:
        if not spark.catalog.tableExists(f"{CATALOG}.{name}"):
            spark.sql(ddl(name))
            created.append(name)
    return created


def main() -> None:
    import bronze_jobs

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    spark = bronze_jobs.build_session("mining-tables")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.silver")
    created = ensure(spark)
    log.info(
        "bảng mới: %s; đã có từ trước: %s",
        created or "–",
        [t for t in TABLES if t not in created] or "–",
    )


if __name__ == "__main__":
    main()
