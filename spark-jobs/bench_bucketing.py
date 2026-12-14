"""Thí nghiệm bucketing (kỹ năng Spark nhóm 4 của IT4931): join theo khóa bucket không cần shuffle.

Silver đã phân vùng `bucket(16, job_uid)`, nhưng chỉ khai báo bucket chưa chứng minh được gì: phải cho thấy Spark
dùng nó để bỏ shuffle khi join. Iceberg làm việc này qua *storage-partitioned join* (SPJ): hai bảng cùng phân vùng
`bucket(N, khóa)` → Spark ghép partition cùng số bucket với nhau, không cần Exchange theo khóa join.

Bảng silver thật còn phân vùng thêm `months(first_seen_ts)` (contract ở repo `joblens`, không đổi ở đây), nên job
chép hai bảng sang namespace thí nghiệm `lab` với cùng một phân vùng `bucket(16, job_uid)`:

  lake.lab.spj_jobs      ← silver.job_postings           (job_uid, level_code)
  lake.lab.spj_snapshot  ← silver.job_postings_snapshot  (job_uid, snapshot_date)

Truy vấn (giống activity_join của analytics_spark): số ngày xuất hiện trung bình theo cấp bậc =
  spj_jobs ⋈ spj_snapshot theo job_uid → gộp theo level_code.

Hai cấu hình, cùng tắt broadcast và AQE để so sánh đúng một thay đổi:
  shuffle   spark.sql.sources.v2.bucketing.enabled = false → sort-merge join, Exchange theo job_uid ở cả hai phía
  spj       bật SPJ (v2.bucketing + preserve-data-grouping của Iceberg) → mong đợi 0 Exchange theo job_uid

Đo: thời gian (1 lần làm nóng + REPEAT lần, lấy trung vị), số Exchange theo job_uid trong kế hoạch, số byte shuffle
ghi (REST API của Spark UI), và kiểm tra hai cấu hình cho cùng kết quả. Xóa hai bảng lab sau khi đo (trừ --keep).

Chạy:  EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh bench_bucketing [--repeat 3]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import statistics
import time
import urllib.request
from datetime import datetime, timezone

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

log = logging.getLogger("bench_bucketing")

RESULT_PREFIX = "s3://joblens/reports/bucket-bench"
BUCKETS = 16

_COMMON = {
    "spark.sql.adaptive.enabled": "false",
    "spark.sql.autoBroadcastJoinThreshold": "-1",
}
CONFIGS = {
    "shuffle": {
        **_COMMON,
        "spark.sql.sources.v2.bucketing.enabled": "false",
        "spark.sql.iceberg.planning.preserve-data-grouping": "false",
    },
    "spj": {
        **_COMMON,
        "spark.sql.sources.v2.bucketing.enabled": "true",
        "spark.sql.sources.v2.bucketing.pushPartValues.enabled": "true",
        "spark.sql.requireAllClusterKeysForCoPartition": "false",
        "spark.sql.iceberg.planning.preserve-data-grouping": "true",
    },
}


def create_tables(
    spark: SparkSession, cat: str, suffix: str, buckets: int = BUCKETS
) -> tuple[str, str]:
    """Chép silver sang hai bảng lab cùng phân vùng bucket(N, job_uid). Tên có hậu tố của lượt chạy: một lượt trước
    xóa dở (bảng còn trong catalog nhưng mất file) không làm hỏng lượt sau."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {cat}.lab")
    jobs, snap = f"{cat}.lab.spj_jobs_{suffix}", f"{cat}.lab.spj_snapshot_{suffix}"
    spark.sql(
        f"CREATE OR REPLACE TABLE {jobs} USING iceberg PARTITIONED BY (bucket({buckets}, job_uid)) "
        f"AS SELECT job_uid, level_code FROM {cat}.silver.job_postings"
    )
    spark.sql(
        f"CREATE OR REPLACE TABLE {snap} USING iceberg PARTITIONED BY (bucket({buckets}, job_uid)) "
        f"AS SELECT job_uid, snapshot_date FROM {cat}.silver.job_postings_snapshot"
    )
    return jobs, snap


def drop_tables(spark: SparkSession, tables) -> list[str]:
    """Xóa bảng lab mà không để lỗi dọn dẹp làm mất kết quả đo. Không dùng PURGE: 14/12/2026 `DROP TABLE … PURGE` lỗi
    NoSuchKey 404 khi Spark tự xóa file mà catalog REST (Lakekeeper) đã xóa → job thất bại sau khi đã đo xong.
    Trả về các bảng không xóa được (đã in lệnh xóa tay qua Trino)."""
    failed = []
    for t in tables:
        try:
            spark.sql(f"DROP TABLE IF EXISTS {t}")
        except Exception as e:  # noqa: BLE001 – dọn dẹp: chỉ cảnh báo
            name = "iceberg." + t.split(".", 1)[1]
            log.warning(
                'không xóa được %s (%s) – xóa tay: bash scripts/trino.sh "DROP TABLE %s"',
                t,
                type(e).__name__,
                name,
            )
            failed.append(t)
    return failed


def query(jobs: DataFrame, snap: DataFrame) -> DataFrame:
    # snapshot có một dòng mỗi tin mỗi ngày → count(*) = số ngày xuất hiện
    days = snap.groupBy("job_uid").agg(F.count("*").alias("days_seen"))
    return (
        jobs.join(days, "job_uid")
        .groupBy("level_code")
        .agg(
            F.count("*").alias("jobs"),
            F.round(F.avg("days_seen"), 4).alias("avg_days_seen"),
        )
    )


def key_exchanges(plan: str, key: str = "job_uid") -> int:
    """Số Exchange (shuffle) phân vùng theo khóa join trong kế hoạch thực thi."""
    return len(re.findall(rf"Exchange hashpartitioning\({key}#\d+", plan))


def has_sort_merge_join(plan: str) -> bool:
    return "SortMergeJoin" in plan


def shuffle_write_bytes(stages: list[dict]) -> int:
    """Tổng byte shuffle ghi của các stage (JSON của /api/v1/applications/<id>/stages)."""
    return sum(int(s.get("shuffleWriteBytes") or 0) for s in stages)


def _stages(spark: SparkSession) -> list[dict] | None:
    url = spark.sparkContext.uiWebUrl
    if not url:
        return None
    app = spark.sparkContext.applicationId
    try:
        with urllib.request.urlopen(
            f"{url}/api/v1/applications/{app}/stages?status=complete", timeout=60
        ) as r:
            return json.loads(r.read())
    except OSError:
        return None


def run_config(
    spark: SparkSession, name: str, jobs: str, snap: str, repeat: int
) -> dict:
    for k, v in CONFIGS[name].items():
        spark.conf.set(k, v)
    times, shuffle = [], []
    plan, rows = "", None
    for i in range(repeat + 1):  # lần 0 làm nóng
        df = query(spark.table(jobs), spark.table(snap))
        before = _stages(spark)
        t0 = time.perf_counter()
        out = df.collect()
        dt = time.perf_counter() - t0
        after = _stages(spark)
        if i > 0:
            times.append(dt)
            if before is not None and after is not None:
                shuffle.append(shuffle_write_bytes(after) - shuffle_write_bytes(before))
        if i == repeat:
            plan = df._jdf.queryExecution().executedPlan().toString()
            # level_code có thể NULL (tin không suy ra được cấp bậc) → sắp với khóa không so None với chuỗi
            rows = sorted(
                ((r["level_code"], r["jobs"], r["avg_days_seen"]) for r in out),
                key=lambda t: (t[0] is None, t[0] or ""),
            )
    return {
        "config": name,
        "seconds_median": round(statistics.median(times), 2),
        "seconds_min": round(min(times), 2),
        "seconds_max": round(max(times), 2),
        "job_uid_exchanges": key_exchanges(plan),
        "sort_merge_join": has_sort_merge_join(plan),
        "shuffle_write_mb": round(statistics.median(shuffle) / 2**20, 2)
        if shuffle
        else None,
        "result_rows": len(rows),
        "_result": rows,
        "_plan": plan,
    }


def table_md(results: list[dict]) -> str:
    cols = ["config", "seconds_median", "seconds_min", "seconds_max", "job_uid_exchanges", "sort_merge_join",
            "shuffle_write_mb", "result_rows"]  # fmt: skip
    lines = ["| " + " | ".join(cols) + " |", "|" + "---|" * len(cols)]
    lines += ["| " + " | ".join(str(r[c]) for c in cols) + " |" for r in results]
    return "\n".join(lines)


def same_results(results: list[dict]) -> bool:
    return len({json.dumps(r["_result"]) for r in results}) == 1


def _upload(body: dict, now: datetime) -> str:
    import boto3
    from botocore.config import Config

    uri = f"{RESULT_PREFIX}/{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    bucket, key = uri.removeprefix("s3://").split("/", 1)
    boto3.client(
        "s3",
        endpoint_url=os.environ["JOBLENS_S3_ENDPOINT"],
        config=Config(s3={"addressing_style": "path"}),
    ).put_object(
        Bucket=bucket,
        Key=key,
        Body=json.dumps(body, ensure_ascii=False, indent=2).encode(),
    )
    return uri


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(
        description="Thí nghiệm bucketing / storage-partitioned join"
    )
    p.add_argument("--repeat", type=int, default=3)
    p.add_argument("--keep", action="store_true", help="giữ hai bảng lab sau khi đo")
    p.add_argument("--no-upload", action="store_true")
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    import bronze_jobs

    spark = bronze_jobs.build_session("bench-bucketing")
    cat = bronze_jobs.CATALOG
    now = datetime.now(timezone.utc)
    # bảng tên cũ do lượt 14/12 xóa dở (nếu còn) – dọn trước, lỗi thì chỉ cảnh báo
    drop_tables(spark, (f"{cat}.lab.spj_jobs", f"{cat}.lab.spj_snapshot"))
    jobs, snap = create_tables(spark, cat, now.strftime("%Y%m%dt%H%M%S"))
    try:
        sizes = {
            "jobs": spark.table(jobs).count(),
            "snapshot": spark.table(snap).count(),
        }
        log.info("kích thước: %s dòng, %s bucket", sizes, BUCKETS)
        results = [run_config(spark, c, jobs, snap, args.repeat) for c in CONFIGS]
        # in và lưu kết quả TRƯỚC khi dọn bảng (lượt 14/12: lỗi dọn dẹp làm mất cả kết quả)
        report(results, sizes, args, now)
    finally:
        if not args.keep:
            drop_tables(spark, (jobs, snap))


def report(results: list[dict], sizes: dict, args, now: datetime) -> None:
    same = same_results(results)
    log.info("Kết quả (giây, trung vị %s lần đo):\n%s", args.repeat, table_md(results))
    log.info("Hai cấu hình cho cùng kết quả: %s", same)
    for r in results:
        log.info("Kế hoạch – %s:\n%s", r["config"], r["_plan"][:4000])
    if not args.no_upload:
        body = {
            "run_at": now.isoformat(),
            "sizes": sizes,
            "buckets": BUCKETS,
            "same_results": same,
            "results": [
                {k: v for k, v in r.items() if k != "_result"} for r in results
            ],
        }
        log.info("đã ghi %s", _upload(body, now))


if __name__ == "__main__":
    main()
