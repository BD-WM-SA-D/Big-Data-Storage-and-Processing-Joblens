"""Nạp bộ Tinix Vietnamese Job Descriptions vào nền tảng – dữ liệu chính từ 06/12/2026 (Web Mining PR #9).

Tinix (Le et al., CareerPathKG, EACL 2026 Industry Track; Hugging Face `tinixai/vietnamese-job-descriptions`,
giấy phép CC BY-NC 4.0 – chỉ dùng cho học tập, nghiên cứu, phải trích dẫn): khoảng 607 nghìn tin mọi ngành,
năm 2022–2026. File parquet gốc nằm trên s3://joblens/raw/tinix/ – tải lên bằng deploy/data/upload-tinix.sh.
Không commit dữ liệu vào git.

Hai đường nạp, một đường xử lý (ADR 0001; docs/adr/0002-tinix-du-lieu-chinh.md):
  --sink bronze   Đường lô (lịch sử): Spark đọc parquet phân tán, đổi mỗi dòng thành message job_posting.v1 bằng
                  mapInPandas (cùng hàm `to_message` với đường Kafka), MERGE vào Iceberg bronze.jobs_raw theo
                  (kafka_topic = 'backfill.tinix', kafka_offset = id Tinix) → chạy lại không sinh trùng.
                  Mặc định lấy các năm đã trọn (2022–2025): tin lịch sử.
                  bash deploy/spark/submit.sh ingest_tinix --sink bronze
  --sink kafka    Đường luồng (tin mới): gửi tin của năm --years (mặc định 2026) vào topic jobs.raw.tinix.v1 với tốc độ
                  --rate tin/giây, như tin mới đăng; job streaming bronze_jobs nạp tiếp. Producer Python
                  (confluent-kafka), không cần Spark: bash deploy/data/replay-tinix.sh

Tinix chỉ có NĂM đăng, không có ngày: tin lịch sử lấy crawl_ts = 01/01 của năm đó (mốc thời gian theo năm, gold
đo xu hướng theo năm – gold.mart_skill_demand_yearly); tin replay lấy crawl_ts = lúc gửi (event time thật của
đường luồng). date_posted để null, không bịa ngày.

source_job_id = cột `id` của Tinix – cùng khóa với Web-mining-joblens/tinix/ (package `tinix` của WM – vì vậy file này tên ingest_tinix, tránh trùng tên khi chép thư viện WM vào image) nên job_uid khớp giữa hai repo.
Email và số điện thoại trong văn bản được che trước khi vào Kafka/bronze (hợp đồng job_posting.v1 không chứa dữ
liệu cá nhân) – cùng nhãn <EMAIL>, <PHONE> với WM.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import os
import re
import sys
from collections.abc import Iterable, Iterator
from datetime import datetime, timezone

SOURCE = "tinix"
BACKFILL_TOPIC = "backfill.tinix"
REPLAY_TOPIC = "jobs.raw.tinix.v1"
DEFAULT_INPUT = "s3://joblens/raw/tinix/"
HISTORY_YEARS = (2022, 2023, 2024, 2025)
LIVE_YEARS = (2026,)
COLUMNS = [
    "id", "year", "job_title", "company_name", "salary", "location", "experience_level", "job_position",
    "job_type", "job_industry", "job_description", "requirements", "benefits",
]  # fmt: skip
TEXT_COLUMNS = ("job_description", "requirements", "benefits")
# ngành công ty của Tinix không mang thông tin (tin không ghi ngành) – cùng tập với WM tinix/clean.py
NO_INDUSTRY = {"chưa xác định", "nghề nghiệp khác", "khác", ""}

log = logging.getLogger("tinix")

_EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
# số Việt Nam 9–11 chữ số, cho phép dấu cách/chấm/gạch giữa các nhóm: 0912 345 678, +84 912.345.678, 028-3812-3456
_PHONE = re.compile(r"(?<![\w.])(?:\+?84|0)(?:[\s.\-]?\d){8,10}(?![\w])")


def mask_pii(text: str | None) -> str | None:
    """Che email và số điện thoại. Giữ nguyên chuỗi khác (lương "8.000.000 - 10.000.000" không bắt đầu bằng 0/84)."""
    if not isinstance(text, str) or not text:
        return text
    return _PHONE.sub("<PHONE>", _EMAIL.sub("<EMAIL>", text))


def _blank(value) -> str | None:
    if value is None or (
        isinstance(value, float) and value != value
    ):  # None hoặc NaN của pandas
        return None
    s = str(value).strip()
    return s or None


def primary_industry(value) -> str | None:
    """Ngành chính: phần đầu của "A / B / C" nếu có ý nghĩa (ngành công ty của Tinix)."""
    parts = [p.strip() for p in (_blank(value) or "").split(" / ") if p.strip()]
    if parts and parts[0].lower() not in NO_INDUSTRY:
        return parts[0]
    return None


def split_locations(value) -> list[str]:
    """Địa điểm Tinix: một hoặc nhiều địa chỉ ngăn bởi ';' hoặc '|'. Giữ nguyên chuỗi – silver chuẩn hóa tỉnh."""
    return [p.strip() for p in re.split(r"[;|]", _blank(value) or "") if p.strip()]


def year_start(year) -> str:
    return f"{int(year):04d}-01-01T00:00:00Z"


def to_message(row: dict, crawl_ts: str | None = None) -> dict:
    """Một dòng Tinix → message job_posting.v1 (schema joblens/schemas/kafka/job_posting.v1.json 1.4.0).

    crawl_ts None: lấy 01/01 của năm đăng (tin lịch sử). content_hash tính trên payload đã che PII, không gồm
    crawl_ts – gửi lại cùng tin ra cùng hash.
    """
    payload = {
        "title": _blank(row.get("job_title")) or "",
        "company_name": _blank(row.get("company_name")),
        "company_id": None,
        "salary_text": _blank(row.get("salary")),
        "locations": split_locations(row.get("location")),
        "experience_text": _blank(row.get("experience_level")),
        "level": _blank(row.get("job_position")),
        "employment_type": _blank(row.get("job_type")),
        "category": primary_industry(row.get("job_industry")),
        "deadline": None,
        "date_posted": None,
        "skill_tags": [],
        "description": mask_pii(_blank(row.get("job_description"))),
        "requirements": mask_pii(_blank(row.get("requirements"))),
        "benefits": mask_pii(_blank(row.get("benefits"))),
    }
    canonical = json.dumps(
        payload, ensure_ascii=False, sort_keys=True, separators=(",", ":")
    )
    return {
        "schema_version": "job_posting.v1",
        "source": SOURCE,
        "source_job_id": str(int(row["id"])),
        "url": None,
        "crawl_ts": crawl_ts or year_start(row["year"]),
        "lastmod": None,
        "content_hash": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "raw_html_uri": None,
        "payload": payload,
    }


def parse_years(value: str) -> tuple[int, ...]:
    """ "2022-2025" hoặc "2026" hoặc "2024,2026" → tuple năm."""
    out: list[int] = []
    for part in value.split(","):
        part = part.strip()
        if "-" in part:
            a, b = (int(x) for x in part.split("-", 1))
            out += range(a, b + 1)
        elif part:
            out.append(int(part))
    return tuple(sorted(set(out)))


# ---------- đường lô: Spark ----------


def _messages_udf(batches: Iterator) -> Iterator:
    """mapInPandas: mỗi lô Arrow các dòng Tinix → (topic, partition, offset, key, value) như bản ghi Kafka."""
    import pandas as pd

    for pdf in batches:
        recs = pdf.to_dict("records")
        msgs = [to_message(r) for r in recs]
        yield pd.DataFrame(
            {
                "topic": BACKFILL_TOPIC,
                "partition": -1,
                "offset": [int(r["id"]) for r in recs],
                "key": [m["source_job_id"].encode() for m in msgs],
                "value": [json.dumps(m, ensure_ascii=False).encode() for m in msgs],
            }
        )


def load_bronze(spark, input_uri: str, years: Iterable[int], limit: int = 0) -> dict:
    """Đọc parquet Tinix (phân tán), MERGE vào bronze.jobs_raw. Trả số đếm để ghi log/báo cáo."""
    from pyspark.sql import functions as F

    import bronze_jobs

    # Image Spark không có Hadoop S3A (Iceberg dùng S3FileIO riêng) → không dùng spark.read.parquet trên s3://.
    # Thay vào đó chia việc theo row group: driver đọc footer parquet (vài KB), mỗi task Spark tự đọc đúng row group
    # của mình thẳng từ S3 bằng Arrow (pyarrow.fs.S3FileSystem, khóa S3 có sẵn trong env executor) và đổi sang
    # message ngay trong mapInPandas – dữ liệu không đi qua driver.
    years = list(years)
    parts = list_row_groups(input_uri)
    if not parts:
        raise ValueError(f"Không thấy file parquet ở {input_uri}")
    log.info(
        "%s file, %s row group → %s task",
        len({p for p, _ in parts}),
        len(parts),
        len(parts),
    )
    tasks = spark.createDataFrame(parts, "path string, row_group int").repartition(
        len(parts)
    )
    kafka_like = tasks.mapInPandas(
        _read_messages(input_uri, years, limit),
        "topic string, partition int, offset long, key binary, value binary",
    )
    # đọc hai lần (đếm lỗi + ghi) nên giữ lại, nhưng CHỈ trên đĩa: payload văn bản của một năm Tinix (~150 nghìn tin)
    # giữ trong bộ nhớ làm executor 1 GiB bị OOMKilled (lần chạy 2025 ngày 08/12, exit 137 ba lần → job dừng)
    from pyspark import StorageLevel

    staged = bronze_jobs.to_bronze(kafka_like).persist(StorageLevel.DISK_ONLY)
    n_bad = staged.filter(~F.col("_valid")).count()
    good = staged.filter(F.col("_valid")).select(*bronze_jobs.BRONZE_COLUMNS)
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {bronze_jobs.CATALOG}.bronze")
    spark.sql(bronze_jobs.DDL)
    before = (
        spark.table(bronze_jobs.TABLE)
        .filter(F.col("kafka_topic") == BACKFILL_TOPIC)
        .count()
    )
    good.createOrReplaceTempView("tinix_new")
    # khóa (kafka_topic, kafka_offset) = (backfill.tinix, id Tinix): chạy lại hay chạy thêm năm không sinh trùng
    spark.sql(
        f"""MERGE INTO {bronze_jobs.TABLE} t USING tinix_new s
            ON t.kafka_topic = s.kafka_topic AND t.kafka_offset = s.kafka_offset
            WHEN NOT MATCHED THEN INSERT *"""
    )
    after = (
        spark.table(bronze_jobs.TABLE)
        .filter(F.col("kafka_topic") == BACKFILL_TOPIC)
        .count()
    )
    staged.unpersist()
    return {
        "years": years,
        "invalid": n_bad,
        "skipped_no_title": count_without_title(input_uri, years),
        "inserted": after - before,
        "backfill_rows": after,
    }


# ---------- đường luồng: Kafka ----------


def count_without_title(input_uri: str, years: Iterable[int]) -> int:
    """Số tin Tinix của `years` không có tiêu đề – bị bỏ khi đọc (tiêu đề bắt buộc ở silver). Chỉ đọc 2 cột nhỏ nên
    driver làm được; đếm để log ghi rõ số bị bỏ thay vì im lặng (bronze ít hơn bản gốc 20 tin, 08/12)."""
    import pyarrow.compute as pc

    t = _open_parquet(input_uri).to_table(
        columns=["year", "job_title"], filter=pc.field("year").isin(list(years))
    )
    titles = pc.utf8_trim_whitespace(pc.fill_null(t["job_title"], ""))
    return int(pc.sum(pc.equal(pc.utf8_length(titles), 0)).as_py() or 0)


def _open_parquet(input_uri: str):
    """pyarrow.dataset trên S3 (SeaweedFS, path-style) hoặc đường dẫn cục bộ – cho đường luồng (đọc trên một máy)."""
    import pyarrow.dataset as ds

    fs, root = _filesystem(input_uri)
    return ds.dataset(root.rstrip("/"), format="parquet", filesystem=fs)


def _filesystem(input_uri: str):
    """(filesystem pyarrow, đường dẫn gốc không có s3://) – S3 của cụm (SeaweedFS, path-style) hoặc ổ cục bộ."""
    from pyarrow import fs

    if not input_uri.startswith("s3://"):
        return fs.LocalFileSystem(), input_uri
    endpoint = os.environ["JOBLENS_S3_ENDPOINT"]
    s3 = fs.S3FileSystem(
        endpoint_override=endpoint.split("://", 1)[-1],
        scheme=endpoint.split("://", 1)[0] if "://" in endpoint else "http",
        access_key=os.environ.get("AWS_ACCESS_KEY_ID")
        or os.environ.get("JOBLENS_S3_ACCESS_KEY_ID"),
        secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY")
        or os.environ.get("JOBLENS_S3_SECRET_ACCESS_KEY"),
        region=os.environ.get("JOBLENS_S3_REGION", "us-east-1"),
        force_virtual_addressing=False,
        # SeaweedFS có thể khởi động lại giữa chừng khi máy quá tải (lần chạy 08/12: liveness probe hỏng, mọi task
        # báo "Could not connect" và job dừng). Thử lại có giãn cách thay vì để task hỏng 4 lần rồi bỏ cả job.
        retry_strategy=fs.AwsStandardS3RetryStrategy(max_attempts=10),
    )
    return s3, input_uri.removeprefix("s3://")


def list_row_groups(input_uri: str) -> list[tuple[str, int]]:
    """Mọi (file, row group) của parquet Tinix – đơn vị chia việc cho Spark. Chỉ đọc footer."""
    import pyarrow.parquet as pq
    from pyarrow import fs as pafs

    fs, root = _filesystem(input_uri)
    info = fs.get_file_info(root.rstrip("/"))
    if info.type == pafs.FileType.File:
        files = [info.path]
    else:
        sel = pafs.FileSelector(root.rstrip("/"), recursive=True)
        files = sorted(
            f.path for f in fs.get_file_info(sel) if f.path.endswith(".parquet")
        )
    out = []
    for path in files:
        with fs.open_input_file(path) as f:
            meta = pq.ParquetFile(f).metadata
        missing = [c for c in COLUMNS if c not in meta.schema.names]
        if missing:
            raise ValueError(f"{path} thiếu cột {missing} – không phải Tinix?")
        out += [(path, i) for i in range(meta.num_row_groups)]
    return out


def _read_messages(input_uri: str, years: list[int], limit: int = 0):
    """mapInPandas: mỗi dòng vào là (file, row group) → đọc row group đó từ S3 theo lô 1.000 dòng, lọc năm và tin
    có tiêu đề, đổi sang bản ghi kiểu Kafka. limit (chỉ để thử) áp cho từng task."""
    wanted = {int(y) for y in years}

    def run(batches: Iterator) -> Iterator:
        import pandas as pd
        import pyarrow.parquet as pq

        fs, _ = _filesystem(input_uri)
        for tasks in batches:
            for path, rg in zip(tasks["path"], tasks["row_group"], strict=True):
                taken = 0
                with fs.open_input_file(path) as f:
                    for batch in pq.ParquetFile(f).iter_batches(
                        batch_size=1000, row_groups=[int(rg)], columns=COLUMNS
                    ):
                        rows = [
                            r
                            for r in batch.to_pylist()
                            if r.get("year") is not None
                            and int(r["year"]) in wanted
                            and (r.get("job_title") or "").strip()
                        ]
                        if limit:
                            rows = rows[: max(limit - taken, 0)]
                        if not rows:
                            continue
                        taken += len(rows)
                        yield next(_messages_udf(iter([pd.DataFrame(rows)])))
                        if limit and taken >= limit:
                            break

    return run


def read_live(input_uri: str, years: Iterable[int], limit: int = 0) -> list[dict]:
    """Tin có tiêu đề của các năm `years`, theo thứ tự id (thứ tự replay cố định), tối đa `limit` tin (0 = tất cả).

    Đọc hai lượt để pod replay (limit 1,5 GiB) không phải giữ cả năm văn bản trong RAM: lượt 1 chỉ đọc id, năm,
    tiêu đề để chọn tin; lượt 2 đọc từng row group, giữ đúng các tin đã chọn. Trước 11/12/2026 đọc thẳng cả năm 2026
    với mọi cột văn bản rồi mới cắt `limit` – pod bị OOMKilled khi chạy test-exactly-once."""
    import pyarrow.compute as pc
    import pyarrow.parquet as pq

    years = [int(y) for y in years]
    keys = _open_parquet(input_uri).to_table(
        columns=["id", "year", "job_title"], filter=pc.field("year").isin(years)
    )
    titles = pc.utf8_trim_whitespace(pc.fill_null(keys["job_title"], ""))
    keys = keys.filter(pc.greater(pc.utf8_length(titles), 0)).sort_by("id")
    if limit:
        keys = keys.slice(0, limit)
    order = {i: n for n, i in enumerate(keys["id"].to_pylist())}
    if not order:
        return []
    rows: list[dict] = []
    fs, _ = _filesystem(input_uri)
    for path, rg in list_row_groups(input_uri):
        with fs.open_input_file(path) as f:
            for batch in pq.ParquetFile(f).iter_batches(
                batch_size=1000, row_groups=[rg], columns=COLUMNS
            ):
                rows.extend(r for r in batch.to_pylist() if r["id"] in order)
        if len(rows) >= len(order):
            break
    return sorted(rows, key=lambda r: order[r["id"]])


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        description="Nạp Tinix vào bronze (đường lô) hoặc replay vào Kafka (đường luồng)"
    )
    p.add_argument(
        "--input",
        default=DEFAULT_INPUT,
        help="parquet Tinix: s3://… (file hoặc thư mục) hoặc cục bộ",
    )
    p.add_argument("--sink", choices=["bronze", "kafka"], default="bronze")
    p.add_argument(
        "--years",
        default="",
        help="ví dụ 2022-2025 hoặc 2026; mặc định bronze 2022-2025, kafka 2026",
    )
    p.add_argument("--limit", type=int, default=0, help="chỉ lấy N tin (0 = tất cả)")
    p.add_argument("--rate", type=float, default=50.0, help="Kafka: số tin/giây")
    p.add_argument("--batch", type=int, default=500, help="Kafka: số tin mỗi lần gửi")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    years = (
        parse_years(args.years)
        if args.years
        else (HISTORY_YEARS if args.sink == "bronze" else LIVE_YEARS)
    )

    if args.sink == "kafka":
        import vietjobs  # dùng chung producer idempotent, giữ tốc độ, event time = lúc gửi

        rows = read_live(args.input, years, args.limit)
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        msgs = [to_message(r, now) for r in rows]
        log.info("đọc %s tin Tinix năm %s từ %s", len(msgs), list(years), args.input)
        vietjobs.replay_to_kafka(
            msgs,
            os.environ["JOBLENS_KAFKA_BOOTSTRAP"],
            args.rate,
            args.batch,
            topic=REPLAY_TOPIC,
        )
        return

    import bronze_jobs

    spark = bronze_jobs.build_session("tinix-bronze")
    stats = load_bronze(spark, args.input, years, args.limit)
    log.info("Tinix → %s: %s", bronze_jobs.TABLE, stats)


if __name__ == "__main__":
    sys.exit(main())
