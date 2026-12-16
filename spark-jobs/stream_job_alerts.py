"""Streaming ghép cảnh báo việc làm: tin mới trên Kafka × đăng ký cảnh báo của người dùng → alerts.job_match.v1.

ADR 0001 D4b của repo `joblens`: app (PTTKHT) ghi đăng ký vào topic compacted `app.alert_subscriptions.v1`
(key = subscription_id); repo này đọc tin mới `jobs.raw.*.v1`, ghép với đăng ký và ghi `alerts.job_match.v1`
(key = user_id) cho app gửi thông báo. Hợp đồng message: joblens/schemas/kafka/alert_subscription.v1.json,
job_match.v1.json.

Luồng xử lý mỗi micro-batch (foreachBatch):
1. Tin mới: parse như bronze (`bronze_jobs.to_bronze`), chuẩn hóa như silver (`normalize_udf`: tỉnh, lương VND)
   rồi gấp chữ (bỏ dấu, chữ thường) tiêu đề + kỹ năng + mô tả để so từ khóa.
2. Đăng ký: đọc lại toàn bộ topic compacted bằng một lần đọc batch Kafka, giữ bản mới nhất của mỗi
   subscription_id (theo updated_ts rồi offset), bỏ bản `delete`. Topic nhỏ (một dòng mỗi đăng ký) nên đọc lại
   mỗi batch rẻ, và đăng ký thêm/sửa/xóa có hiệu lực ngay từ micro-batch sau – không cần state riêng.
3. Ghép: broadcast bảng đăng ký (nhỏ) rồi lọc theo điều kiện – stream–static join không shuffle phía tin.
4. Ghi Kafka `alerts.job_match.v1`, key = user_id.
5. Bản sao vào MongoDB `joblens.job_alerts` (upsert theo match_id) cho dashboard Grafana "JobLens – Live".

Luật ghép (mỗi nhóm điều kiện có giá trị đều phải đạt – AND; trong một nhóm chỉ cần một giá trị – OR):
* keywords: từ khóa (đã gấp chữ) xuất hiện nguyên từ trong tiêu đề, kỹ năng hoặc mô tả của tin.
  Gấp chữ chỉ giữ chữ và số, nên ký tự đặc biệt mất ("C++" thành "c") – giới hạn đã biết.
* skill_ids: trùng một kỹ năng của tin (`skill_tags` trong payload, đã gấp chữ). Kỹ năng do mô hình WM trích
  chạy theo lô, chưa có lúc tin mới đến – đây là so khớp gần đúng.
* location_codes: tin có ít nhất một tỉnh trong danh sách.
* salary_min_vnd: lương cao nhất của tin (VND/tháng; thiếu thì lương thấp nhất) ≥ mức yêu cầu. Tin không ghi
  lương (thỏa thuận) **không** đạt điều kiện lương.
* Đăng ký không có điều kiện nào thì không ghép tin nào (tránh gửi mọi tin).

Giao nhận: offset Kafka nằm trong checkpoint; sink Kafka là at-least-once – chạy lại một micro-batch sau sự cố
có thể gửi lại cùng cảnh báo. match_id = sha1(subscription_id:job_uid) cố định nên app bỏ trùng được (hợp đồng
job_match.v1). Tin cũ được crawl lại cũng cho cùng match_id.

Chạy:  bash deploy/spark/submit.sh stream_job_alerts [--trigger "10 seconds"] [--starting-offsets latest]
Thử:   bash scripts/demo-job-alerts.sh
"""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import datetime

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

import bronze_jobs
import normalize
from silver_job_postings import normalize_udf

SUB_TOPIC = "app.alert_subscriptions.v1"
OUT_TOPIC = "alerts.job_match.v1"
MATCHER_VERSION = "stream_job_alerts/1"
# Bản sao cảnh báo trong MongoDB (tầng phục vụ của repo này) để dashboard Grafana "JobLens – Live" đọc qua Trino;
# Kafka alerts.job_match.v1 vẫn là đầu ra theo hợp đồng. Upsert theo match_id nên chạy lại không sinh trùng.
MONGO_DB = "joblens"
MONGO_COLLECTION = "job_alerts"
TRINO_FIELDS = [  # xem stream_province_windows.TRINO_FIELDS: ghi sẵn lược đồ cho connector MongoDB của Trino
    ("_id", "varchar"),
    ("subscription_id", "varchar"),
    ("user_id", "varchar"),
    ("job_uid", "varchar"),
    ("title", "varchar"),
    ("company_name", "varchar"),
    ("matched_on", "varchar"),
    ("matched_ts", "timestamp(3)"),
    ("job_crawl_ts", "timestamp(3)"),
    ("delay_s", "double"),
    ("batch_id", "bigint"),
]
TS_FORMAT = (
    "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"  # session timeZone = UTC (bronze_jobs.build_session)
)

SUB_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.StringType()),
        T.StructField("subscription_id", T.StringType()),
        T.StructField("user_id", T.StringType()),
        T.StructField("action", T.StringType()),
        T.StructField("updated_ts", T.StringType()),
        T.StructField(
            "criteria",
            T.StructType(
                [
                    T.StructField("keywords", T.ArrayType(T.StringType())),
                    T.StructField("skill_ids", T.ArrayType(T.StringType())),
                    T.StructField("location_codes", T.ArrayType(T.StringType())),
                    T.StructField("salary_min_vnd", T.LongType()),
                ]
            ),
        ),
    ]
)

log = logging.getLogger("stream_job_alerts")


@F.udf(T.StringType())
def fold_udf(text):
    return normalize.fold(text)


@F.udf(T.ArrayType(T.StringType()))
def fold_all_udf(items):
    return [f for f in (normalize.fold(x) for x in (items or [])) if f]


def new_jobs(raw: DataFrame) -> DataFrame:
    """Dòng Kafka jobs.raw.* → một dòng mỗi tin: khóa, tiêu đề, tỉnh, lương và chữ đã gấp để so từ khóa."""
    rows = bronze_jobs.to_bronze(raw).filter(F.col("_valid"))
    n = rows.withColumn("n", normalize_udf("payload_json"))
    return n.select(
        F.sha1(F.concat_ws(":", "source", "source_job_id")).alias(
            "job_uid"
        ),  # = joblens_contracts.job_uid
        F.col("crawl_ts"),
        F.col("n.title").alias("title"),
        F.col("n.company_name").alias("company_name"),
        F.col("_url").alias("url"),
        F.coalesce(F.col("n.location_codes"), F.array().cast("array<string>")).alias(
            "location_codes"
        ),
        F.coalesce(F.col("n.salary_max_vnd"), F.col("n.salary_min_vnd")).alias(
            "salary_top_vnd"
        ),
        fold_all_udf(F.col("n.skill_tags")).alias("skills_folded"),
        F.concat(
            F.lit(" "),
            fold_udf(
                F.concat_ws(
                    " ",
                    F.col("n.title"),
                    F.array_join(F.col("n.skill_tags"), " "),
                    F.col("n.description"),
                )
            ),
            F.lit(" "),
        ).alias("text_folded"),
    ).filter(F.col("title") != "")


def latest_subscriptions(sub_raw: DataFrame) -> DataFrame:
    """Dòng Kafka app.alert_subscriptions.v1 → đăng ký đang hiệu lực (bản mới nhất mỗi subscription_id, bỏ delete).

    Từ khóa và kỹ năng gấp chữ sẵn; danh sách rỗng nghĩa là không lọc theo nhóm đó."""
    from pyspark.sql import Window

    m = F.from_json(F.col("value").cast("string"), SUB_SCHEMA)
    subs = sub_raw.select(m.alias("m"), F.col("offset")).filter(
        (F.col("m.schema_version") == "alert_subscription.v1")
        & F.col("m.subscription_id").isNotNull()
        & F.col("m.user_id").isNotNull()
    )
    w = Window.partitionBy("m.subscription_id").orderBy(
        F.to_timestamp("m.updated_ts").desc_nulls_last(), F.col("offset").desc()
    )
    empty = F.array().cast("array<string>")
    return (
        subs.withColumn("_rank", F.row_number().over(w))
        .filter((F.col("_rank") == 1) & (F.col("m.action") == "upsert"))
        .select(
            F.col("m.subscription_id").alias("subscription_id"),
            F.col("m.user_id").alias("user_id"),
            fold_all_udf(F.coalesce("m.criteria.keywords", empty)).alias("kw"),
            fold_all_udf(F.coalesce("m.criteria.skill_ids", empty)).alias("sk"),
            F.coalesce("m.criteria.location_codes", empty).alias("loc"),
            F.col("m.criteria.salary_min_vnd").alias("salary_min_vnd"),
        )
    )


def _hits(values: str, cond) -> Column:
    return F.filter(F.col(values), cond)


def match(jobs: DataFrame, subs: DataFrame) -> DataFrame:
    """Ghép tin × đăng ký theo luật ở đầu file. Bảng đăng ký nhỏ → broadcast."""
    kw_hit = _hits(
        "kw",
        lambda k: F.position(F.concat(F.lit(" "), k, F.lit(" ")), F.col("text_folded"))
        > 0,
    )
    sk_hit = _hits("sk", lambda s: F.array_contains(F.col("skills_folded"), s))
    loc_hit = F.array_intersect(F.col("loc"), F.col("location_codes"))
    has_any = (
        (F.size("kw") > 0)
        | (F.size("sk") > 0)
        | (F.size("loc") > 0)
        | F.col("salary_min_vnd").isNotNull()
    )
    ok = (
        has_any
        & ((F.size("kw") == 0) | (F.size(kw_hit) > 0))
        & ((F.size("sk") == 0) | (F.size(sk_hit) > 0))
        & ((F.size("loc") == 0) | (F.size(loc_hit) > 0))
        & (
            F.col("salary_min_vnd").isNull()
            | (
                F.col("salary_top_vnd").isNotNull()
                & (F.col("salary_top_vnd") >= F.col("salary_min_vnd"))
            )
        )
    )
    return (
        jobs.crossJoin(F.broadcast(subs))
        .filter(ok)
        .select(
            "subscription_id",
            "user_id",
            "job_uid",
            "crawl_ts",
            "title",
            "company_name",
            "url",
            kw_hit.alias("hit_keywords"),
            sk_hit.alias("hit_skill_ids"),
            loc_hit.alias("hit_location_codes"),
        )
    )


def to_messages(matches: DataFrame, matched_ts: Column | None = None) -> DataFrame:
    """Kết quả ghép → (key, value) theo job_match.v1. Một tin trùng nhiều lần trong batch (crawl lại) chỉ giữ một."""
    ts = matched_ts if matched_ts is not None else F.current_timestamp()
    body = F.struct(
        F.lit("job_match.v1").alias("schema_version"),
        F.sha1(F.concat_ws(":", "subscription_id", "job_uid")).alias("match_id"),
        "subscription_id",
        "user_id",
        "job_uid",
        F.date_format(ts, TS_FORMAT).alias("matched_ts"),
        F.date_format("crawl_ts", TS_FORMAT).alias("job_crawl_ts"),
        "title",
        "company_name",
        "url",
        F.struct(
            F.col("hit_keywords").alias("keywords"),
            F.col("hit_skill_ids").alias("skill_ids"),
            F.col("hit_location_codes").alias("location_codes"),
        ).alias("matched_on"),
        F.lit(MATCHER_VERSION).alias("matcher_version"),
    )
    return matches.dropDuplicates(["subscription_id", "job_uid"]).select(
        F.col("user_id").alias("key"),
        F.to_json(body, {"ignoreNullFields": "false"}).alias("value"),
    )


def read_subscriptions(spark: SparkSession, bootstrap: str) -> DataFrame:
    """Đọc batch toàn bộ topic đăng ký (compacted). Topic chưa có message nào thì trả bảng rỗng."""
    return (
        spark.read.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", SUB_TOPIC)
        .option("startingOffsets", "earliest")
        .option("endingOffsets", "latest")
        .load()
    )


def _ts(s: str) -> datetime:
    return datetime.fromisoformat(s.replace("Z", "+00:00"))


def province_names() -> dict[str, str]:
    """{location_code: tên tỉnh} từ bảng địa điểm (dbt/seeds/locations_2025.csv) – để dashboard hiện "Hà Nội" thay
    vì "01" ở cột matched_on. Không đọc được thì trả rỗng (giữ mã)."""
    import csv

    try:
        with open(normalize._default_locations_csv(), encoding="utf-8") as f:
            return {
                r["location_code"]: r["name"].removeprefix("Thành phố ")
                for r in csv.DictReader(f)
            }
    except (OSError, KeyError):
        return {}


def to_documents(
    values: list[str], batch_id: int, names: dict[str, str] | None = None
) -> list[dict]:
    """Message job_match.v1 (chuỗi JSON) → document MongoDB phẳng cho dashboard: _id = match_id, điều kiện khớp gộp
    thành một chuỗi, delay_s = matched_ts − job_crawl_ts (giây)."""
    docs = []
    for v in values:
        m = json.loads(v)
        on = m["matched_on"]
        matched, crawled = _ts(m["matched_ts"]), _ts(m["job_crawl_ts"])
        docs.append(
            {
                "_id": m["match_id"],
                "subscription_id": m["subscription_id"],
                "user_id": m["user_id"],
                "job_uid": m["job_uid"],
                "title": m["title"],
                "company_name": m["company_name"],
                "matched_on": ", ".join(
                    on["keywords"]
                    + on["skill_ids"]
                    + [(names or {}).get(c, c) for c in on["location_codes"]]
                ),
                "matched_ts": matched,
                "job_crawl_ts": crawled,
                "delay_s": round((matched - crawled).total_seconds(), 1),
                "batch_id": batch_id,
            }
        )
    return docs


def mongo_sink(url: str | None):
    """Hàm ghi bản sao cảnh báo vào MongoDB; không có JOBLENS_MONGO_URL thì bỏ qua (job vẫn chạy chỉ với Kafka)."""
    if not url:
        return lambda docs: None
    from pymongo import MongoClient, ReplaceOne

    db = MongoClient(url, tz_aware=True).get_default_database(MONGO_DB)
    if MONGO_COLLECTION not in db.list_collection_names():
        # tạo sẵn: Trino chỉ thấy bảng khi collection đã có, nếu không ô dashboard báo lỗi tới cảnh báo đầu tiên
        db.create_collection(MONGO_COLLECTION)
    coll = db[MONGO_COLLECTION]
    coll.create_index([("matched_ts", -1)])
    coll.database["_schema"].replace_one(
        {"table": MONGO_COLLECTION},
        {
            "table": MONGO_COLLECTION,
            "fields": [
                {"name": n, "type": t, "hidden": False} for n, t in TRINO_FIELDS
            ],
        },
        upsert=True,
    )

    def write(docs: list[dict]) -> None:
        if docs:
            coll.bulk_write(
                [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in docs]
            )

    return write


def batch_writer(bootstrap: str, to_mongo=lambda docs: None):
    names = province_names()

    def write(batch: DataFrame, batch_id: int) -> None:
        jobs = batch.persist()
        try:
            n_jobs = jobs.count()
            if not n_jobs:
                return
            subs = latest_subscriptions(
                read_subscriptions(batch.sparkSession, bootstrap)
            ).persist()
            n_subs = subs.count()
            msgs = to_messages(match(jobs, subs)).persist()
            n_out = msgs.count()
            if n_out:
                (
                    msgs.write.format("kafka")
                    .option("kafka.bootstrap.servers", bootstrap)
                    .option("topic", OUT_TOPIC)
                    .save()
                )
                to_mongo(
                    to_documents(
                        [r.value for r in msgs.select("value").collect()],
                        batch_id,
                        names,
                    )
                )
            log.info(
                "batch %s: %s tin mới × %s đăng ký → %s cảnh báo",
                batch_id,
                n_jobs,
                n_subs,
                n_out,
            )
            subs.unpersist()
            msgs.unpersist()
        finally:
            jobs.unpersist()

    return write


def start(
    spark: SparkSession,
    trigger: str = "10 seconds",
    starting_offsets: str = "latest",
    checkpoint: str = "job_alerts",
    once: bool = False,
):
    """Bắt đầu truy vấn job_alerts trên session cho sẵn; trả (StreamingQuery, thư mục checkpoint).
    Dùng riêng (main) hoặc chung một ứng dụng Spark với truy vấn khác (stream_demo.py)."""
    bootstrap = os.environ["JOBLENS_KAFKA_BOOTSTRAP"]
    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribePattern", bronze_jobs.TOPIC_PATTERN)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "false")
        .load()
    )
    ckpt = os.path.join(
        os.environ.get("JOBLENS_CHECKPOINT_DIR", "/checkpoints"), checkpoint
    )
    writer = (
        new_jobs(raw)
        .writeStream.queryName("job_alerts")
        .foreachBatch(
            batch_writer(bootstrap, mongo_sink(os.environ.get("JOBLENS_MONGO_URL")))
        )
        .option("checkpointLocation", ckpt)
    )
    writer = (
        writer.trigger(availableNow=True)
        if once
        else writer.trigger(processingTime=trigger)
    )
    return writer.start(), ckpt


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument("--starting-offsets", default="latest")
    p.add_argument(
        "--checkpoint",
        default="job_alerts",
        help="Tên thư mục checkpoint; tên mới = bắt đầu lại",
    )
    p.add_argument(
        "--once",
        action="store_true",
        help="Xử lý dữ liệu đang có rồi dừng (availableNow)",
    )
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    spark: SparkSession = bronze_jobs.build_session("stream-job-alerts")
    query, ckpt = start(
        spark,
        trigger=args.trigger,
        starting_offsets=args.starting_offsets,
        checkpoint=args.checkpoint,
        once=args.once,
    )
    log.info(
        "bắt đầu: %s × %s → %s, checkpoint %s",
        bronze_jobs.TOPIC_PATTERN,
        SUB_TOPIC,
        OUT_TOPIC,
        ckpt,
    )
    query.awaitTermination()


if __name__ == "__main__":
    main()
