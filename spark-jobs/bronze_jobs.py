"""Nạp tin tuyển dụng thô từ Kafka (jobs.raw.*.v1) vào bảng Iceberg bronze.jobs_raw.

Đường B (streaming) trong thí nghiệm batch vs streaming (docs/project-plan/03): Spark Structured Streaming,
trigger 1 phút, checkpoint trên volume của driver. Chạy với --once để xử lý hết dữ liệu đang có rồi dừng
(trigger availableNow) – dùng cho smoke test và đường A.

Cột và kiểu theo contract joblens/schemas/tables/bronze/jobs_raw.yaml; message theo
joblens/schemas/kafka/job_posting.v1.json. Không parse HTML, không chuẩn hóa (việc của silver – ADR 0001 D1, D2).

Cấu hình qua biến môi trường (xem deploy/spark/):
    JOBLENS_KAFKA_BOOTSTRAP, JOBLENS_CATALOG_URI, JOBLENS_CATALOG_WAREHOUSE,
    JOBLENS_S3_ENDPOINT, JOBLENS_S3_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY,
    JOBLENS_CHECKPOINT_DIR
"""

from __future__ import annotations

import argparse
import logging
import os

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

CATALOG = "lake"
TABLE = f"{CATALOG}.bronze.jobs_raw"
TOPIC_PATTERN = r"jobs\.raw\.[a-z0-9_]+\.v1"

# Trường đọc từ value JSON. payload giữ nguyên dạng chuỗi JSON (cột payload_json).
MESSAGE_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.StringType()),
        T.StructField("source", T.StringType()),
        T.StructField("source_job_id", T.StringType()),
        T.StructField("crawl_ts", T.StringType()),
        T.StructField("content_hash", T.StringType()),
        T.StructField("raw_html_uri", T.StringType()),
    ]
)

# Thứ tự và kiểu cột của bronze.jobs_raw (khớp contract – tests/test_bronze_jobs.py kiểm tra)
BRONZE_COLUMNS = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingest_ts",
    "source",
    "source_job_id",
    "schema_version",
    "crawl_ts",
    "content_hash",
    "raw_html_uri",
    "payload_json",
]
REQUIRED = [c for c in BRONZE_COLUMNS if c != "raw_html_uri"]

DDL = f"""
CREATE TABLE IF NOT EXISTS {TABLE} (
    kafka_topic     STRING    NOT NULL COMMENT 'Topic nguồn',
    kafka_partition INT       NOT NULL COMMENT 'Partition',
    kafka_offset    BIGINT    NOT NULL COMMENT 'Offset',
    ingest_ts       TIMESTAMP NOT NULL COMMENT 'Thời điểm ghi vào bronze (UTC)',
    source          STRING    NOT NULL COMMENT 'topcv | itviec | vietjobs | tinix | synthetic',
    source_job_id   STRING    NOT NULL COMMENT 'ID tin trên nguồn (Kafka key)',
    schema_version  STRING    NOT NULL COMMENT 'Ví dụ job_posting.v1',
    crawl_ts        TIMESTAMP NOT NULL COMMENT 'Event time – dùng cho watermark',
    content_hash    STRING    NOT NULL COMMENT 'SHA-256 payload',
    raw_html_uri    STRING             COMMENT 'Đường dẫn HTML thô trên S3',
    payload_json    STRING    NOT NULL COMMENT 'Payload nguyên trạng dạng JSON'
)
USING iceberg
PARTITIONED BY (days(ingest_ts), source)
TBLPROPERTIES (
    'format-version' = '2',
    'write.parquet.compression-codec' = 'zstd',
    'comment' = 'Message jobs.raw.*.v1 nạp nguyên trạng từ Kafka – contract joblens bronze.jobs_raw 0.1.0'
)
"""

ERRORS_TABLE = f"{CATALOG}.bronze.ingest_errors"
ERRORS_DDL = f"""
CREATE TABLE IF NOT EXISTS {ERRORS_TABLE} (
    kafka_topic     STRING    NOT NULL,
    kafka_partition INT       NOT NULL,
    kafka_offset    BIGINT    NOT NULL,
    ingest_ts       TIMESTAMP NOT NULL,
    kafka_key       STRING,
    reason          STRING    NOT NULL COMMENT 'invalid_json | missing:<cột,…>',
    value_prefix    STRING             COMMENT '2000 ký tự đầu của message'
)
USING iceberg
PARTITIONED BY (days(ingest_ts))
TBLPROPERTIES (
    'format-version' = '2',
    'comment' = 'Message bị loại khi nạp bronze, kèm lý do (bảng nội bộ của repo Big Data – không có contract)'
)
"""
ERROR_COLUMNS = [
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "ingest_ts",
    "kafka_key",
    "reason",
    "value_prefix",
]

log = logging.getLogger("bronze_jobs")


def to_bronze(kafka_df: DataFrame, ingest_ts: Column | None = None) -> DataFrame:
    """Chuyển DataFrame nguồn Kafka (key, value, topic, partition, offset…) thành các cột của bronze.jobs_raw.

    Bản ghi thiếu trường bắt buộc hoặc JSON hỏng bị loại (cột `_valid`); hàm trả về cả cột này để
    job đếm và ghi log, rồi bỏ đi trước khi ghi bảng.
    """
    value = F.col("value").cast("string")
    msg = F.from_json(value, MESSAGE_SCHEMA)
    out = kafka_df.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("long").alias("kafka_offset"),
        (ingest_ts if ingest_ts is not None else F.current_timestamp()).alias(
            "ingest_ts"
        ),
        msg["source"].alias("source"),
        # Kafka key = source_job_id (docs/03); thiếu key thì lấy từ value
        F.coalesce(F.col("key").cast("string"), msg["source_job_id"]).alias(
            "source_job_id"
        ),
        msg["schema_version"].alias("schema_version"),
        F.to_timestamp(msg["crawl_ts"]).alias("crawl_ts"),
        msg["content_hash"].alias("content_hash"),
        msg["raw_html_uri"].alias("raw_html_uri"),
        F.get_json_object(value, "$.payload").alias("payload_json"),
        value.alias("_value"),
        F.col("key").cast("string").alias("_key"),
        # không ghi vào bảng; job ghép cảnh báo (stream_job_alerts) cần url để gửi kèm
        F.get_json_object(value, "$.url").alias("_url"),
    )
    valid = F.lit(True)
    for c in REQUIRED:
        valid = valid & F.col(c).isNotNull()
    missing = F.concat_ws(",", *[F.when(F.col(c).isNull(), F.lit(c)) for c in REQUIRED])
    reason = (
        F.when(valid, F.lit(None).cast("string"))
        .when(F.try_parse_json("_value").isNull(), F.lit("invalid_json"))
        .otherwise(F.concat(F.lit("missing:"), missing))
    )
    return (
        out.withColumn("_valid", valid)
        .withColumn("_reason", reason)
        .withColumn("_value_prefix", F.substring("_value", 1, 2000))
        .drop("_value")
    )


def errors(rows: DataFrame) -> DataFrame:
    """Dòng bị loại của to_bronze → cột của bronze.ingest_errors (cách ly kèm lý do, thay vì bỏ im lặng)."""
    return rows.filter(~F.col("_valid")).select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "ingest_ts",
        F.col("_key").alias("kafka_key"),
        F.col("_reason").alias("reason"),
        F.col("_value_prefix").alias("value_prefix"),
    )


def build_session(app_name: str = "bronze-jobs") -> SparkSession:
    """SparkSession với catalog Iceberg REST "lake" → Lakekeeper, file trên SeaweedFS qua S3FileIO."""
    env = os.environ
    return (
        SparkSession.builder.appName(app_name)
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.session.timeZone", "UTC")
        # Số đo cho Prometheus (deploy/monitoring): driver mở /metrics/prometheus trên cổng UI 4040; với job
        # streaming có thêm tốc độ vào/xử lý, độ trễ batch, số dòng state theo tên query, ví dụ
        # metrics_joblens_driver_spark_streaming_bronze_jobs_inputRate_total_Value. Pod driver được gắn annotation
        # prometheus.io/scrape trong deploy/spark/submit.sh.
        .config("spark.ui.prometheus.enabled", "true")
        .config("spark.sql.streaming.metricsEnabled", "true")
        .config("spark.metrics.namespace", "joblens")
        .config(
            "spark.metrics.conf.*.sink.prometheusServlet.class",
            "org.apache.spark.metrics.sink.PrometheusServlet",
        )
        .config(
            "spark.metrics.conf.*.sink.prometheusServlet.path", "/metrics/prometheus"
        )
        .config(f"spark.sql.catalog.{CATALOG}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{CATALOG}.type", "rest")
        .config(f"spark.sql.catalog.{CATALOG}.uri", env["JOBLENS_CATALOG_URI"])
        .config(
            f"spark.sql.catalog.{CATALOG}.warehouse",
            env.get("JOBLENS_CATALOG_WAREHOUSE", "joblens"),
        )
        .config(
            f"spark.sql.catalog.{CATALOG}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO"
        )
        .config(f"spark.sql.catalog.{CATALOG}.s3.endpoint", env["JOBLENS_S3_ENDPOINT"])
        .config(f"spark.sql.catalog.{CATALOG}.s3.path-style-access", "true")
        .config(
            f"spark.sql.catalog.{CATALOG}.client.region",
            env.get("JOBLENS_S3_REGION", "us-east-1"),
        )
        .getOrCreate()
    )


# ---------- exactly-once cho foreachBatch ----------
# foreachBatch chỉ đảm bảo at-least-once: driver chết sau khi append vào Iceberg nhưng trước khi checkpoint ghi batch
# xong thì lần chạy lại xử lý lại đúng batch đó (cùng batch_id, cùng offset) → dòng trùng. Cách sửa: mỗi lần append gắn
# khóa "<query id>:<batch id>" vào summary của snapshot Iceberg; trước khi ghi, tìm khóa trong bảng metadata
# `<bảng>.snapshots` – đã có thì bỏ qua. Query id nằm trong checkpoint nên giữ nguyên qua các lần khởi động lại.
# Kiểm bằng scripts/test-exactly-once.sh (giết driver giữa lúc replay).
BATCH_PROP = "joblens.stream-batch"


def stream_batch_key(spark: SparkSession, batch_id: int) -> str | None:
    """Khóa của micro-batch: query id (Spark đặt làm local property của luồng chạy batch) + batch id."""
    qid = spark.sparkContext.getLocalProperty("sql.streaming.queryId")
    return f"{qid}:{batch_id}" if qid else None


def batch_committed(spark: SparkSession, table: str, key: str) -> bool:
    rows = spark.sql(
        f"SELECT 1 FROM {table}.snapshots WHERE summary['{BATCH_PROP}'] = '{key}' LIMIT 1"
    ).take(1)
    return bool(rows)


def append_once(df: DataFrame, table: str, key: str | None) -> bool:
    """Append nếu batch chưa từng được ghi vào bảng; trả False khi bỏ qua vì đã ghi (lần chạy lại sau sự cố)."""
    if (
        key is None
    ):  # không lấy được query id: ghi như cũ (at-least-once), không đoán để tránh bỏ sót
        log.warning("không có sql.streaming.queryId – ghi %s không kiểm trùng", table)
        df.writeTo(table).append()
        return True
    if batch_committed(df.sparkSession, table, key):
        log.warning(
            "batch %s đã có trong %s (chạy lại sau sự cố) – bỏ qua, không ghi trùng",
            key,
            table,
        )
        return False
    df.writeTo(table).option(f"snapshot-property.{BATCH_PROP}", key).append()
    return True


def start(
    spark: SparkSession,
    trigger: str = "1 minute",
    starting_offsets: str = "earliest",
    max_offsets_per_trigger: int = 10000,
    once: bool = False,
    crash_after_rows: int = 0,
):
    """Tạo bảng nếu chưa có rồi bắt đầu truy vấn bronze_jobs trên session cho sẵn; trả StreamingQuery (không chờ).
    Dùng riêng (main) hoặc chung một ứng dụng Spark với các truy vấn khác (stream_demo.py)."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
    spark.sql(DDL)
    spark.sql(ERRORS_DDL)

    kafka_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["JOBLENS_KAFKA_BOOTSTRAP"])
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", starting_offsets)
        .option("maxOffsetsPerTrigger", max_offsets_per_trigger)
        # Dev: retention ngắn có thể xóa offset chưa đọc – không dừng job, chỉ cảnh báo
        .option("failOnDataLoss", "false")
        .load()
    )
    rows = to_bronze(kafka_df)

    written = [0]  # số dòng đã ghi trong lần chạy này (cho --crash-after-rows)

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        batch = batch.persist()
        bad_rows = errors(batch)
        bad = bad_rows.count()
        good = batch.filter(F.col("_valid")).select(*BRONZE_COLUMNS)
        n = good.count()
        key = stream_batch_key(batch.sparkSession, batch_id)
        if n:
            append_once(good, TABLE, key)
        if bad:  # cách ly kèm lý do (bronze.ingest_errors) – trước đây chỉ đếm rồi bỏ
            append_once(bad_rows, ERRORS_TABLE, key)
        written[0] += n
        if crash_after_rows and written[0] >= crash_after_rows:
            # tình huống xấu nhất cho foreachBatch: dữ liệu đã vào Iceberg, checkpoint chưa ghi batch này xong
            log.error(
                "THỬ CHỊU LỖI: thoát đột ngột sau batch %s (%s dòng đã ghi)",
                batch_id,
                written[0],
            )
            os._exit(1)
        log.info(
            "batch %s: ghi %s dòng, cách ly %s dòng hỏng/thiếu trường vào bronze.ingest_errors",
            batch_id,
            n,
            bad,
        )
        batch.unpersist()

    # tên query cố định → tên số đo Prometheus cố định (không theo id ngẫu nhiên của query)
    writer = (
        rows.writeStream.queryName("bronze_jobs")
        .foreachBatch(write_batch)
        .option(
            "checkpointLocation",
            os.path.join(
                os.environ.get("JOBLENS_CHECKPOINT_DIR", "/checkpoints"), "bronze_jobs"
            ),
        )
    )
    writer = (
        writer.trigger(availableNow=True)
        if once
        else writer.trigger(processingTime=trigger)
    )
    return writer.start()


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument(
        "--once",
        action="store_true",
        help="Xử lý hết dữ liệu đang có rồi dừng (availableNow)",
    )
    p.add_argument(
        "--trigger", default="1 minute", help="Chu kỳ micro-batch khi chạy liên tục"
    )
    p.add_argument("--starting-offsets", default="earliest")
    p.add_argument("--max-offsets-per-trigger", type=int, default=10000)
    p.add_argument(
        "--crash-after-rows",
        type=int,
        default=0,
        help="CHỈ ĐỂ THỬ CHỊU LỖI: thoát đột ngột ngay sau khi ghi đủ N dòng (sau commit Iceberg, trước checkpoint)",
    )
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    spark = build_session()
    query = start(
        spark,
        trigger=args.trigger,
        starting_offsets=args.starting_offsets,
        max_offsets_per_trigger=args.max_offsets_per_trigger,
        once=args.once,
        crash_after_rows=args.crash_after_rows,
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
