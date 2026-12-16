"""Ba truy vấn Structured Streaming trong MỘT ứng dụng Spark cho buổi demo (scripts/demo-live.sh).

bronze_jobs (Kafka → Iceberg bronze, exactly-once), province_windows (cửa sổ × tỉnh có watermark → MongoDB) và
job_alerts (tin mới × đăng ký → alerts.job_match.v1 + MongoDB) đọc cùng các topic jobs.raw.*.v1. Chạy ba ứng dụng
riêng tốn ba JVM driver (~2 GiB mỗi pod): buổi tập dượt 16/12 trên máy 11 GB làm pod job_alerts chết và lần nạp
image bị hệ điều hành giết (exit 137). Một SparkSession chạy được nhiều truy vấn song song: mỗi truy vấn vẫn có
checkpoint, tên (queryName → metric Prometheus) và trigger riêng; driver, bộ nhớ và worker Python dùng chung.

Mỗi truy vấn dùng đúng hàm start() của job riêng – không có logic thứ hai. Giết pod này rồi chạy lại cùng
--checkpoint-suffix: cả ba đọc tiếp từ offset trong checkpoint của mình.

Chạy:  EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh stream_demo --checkpoint-suffix 20261216
"""

from __future__ import annotations

import argparse
import logging
import time

import bronze_jobs
import stream_job_alerts
import stream_province_windows

log = logging.getLogger("stream_demo")


def main(argv: list[str] | None = None) -> None:
    p = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    p.add_argument("--trigger", default="10 seconds")
    p.add_argument(
        "--checkpoint-suffix",
        required=True,
        help="Hậu tố checkpoint của province_windows và job_alerts (giá trị mới = bắt đầu từ dữ liệu mới nhất; "
        "bronze_jobs luôn giữ checkpoint chính để exactly-once vào bảng bronze)",
    )
    args = p.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )

    spark = bronze_jobs.build_session("stream-demo")
    queries = [
        bronze_jobs.start(spark, trigger=args.trigger, starting_offsets="earliest"),
        stream_province_windows.start(
            spark,
            trigger=args.trigger,
            checkpoint=f"province_windows_demo_{args.checkpoint_suffix}",
        )[0],
        stream_job_alerts.start(
            spark,
            trigger=args.trigger,
            checkpoint=f"job_alerts_demo_{args.checkpoint_suffix}",
        )[0],
    ]
    log.info(
        "bắt đầu %s truy vấn: %s", len(queries), ", ".join(q.name for q in queries)
    )

    # In tiến độ mỗi truy vấn mỗi 30 giây cho log (kubectl logs) – dừng khi một truy vấn lỗi
    while all(q.isActive for q in queries):
        spark.streams.awaitAnyTermination(30)
        spark.streams.resetTerminated()
        for q in queries:
            prog = q.lastProgress or {}
            log.info(
                "%s: batch %s, %s dòng vào, %s ms",
                q.name,
                prog.get("batchId"),
                prog.get("numInputRows"),
                (prog.get("durationMs") or {}).get("triggerExecution"),
            )
    for q in queries:
        if not q.isActive and q.exception():
            log.error("%s dừng vì lỗi: %s", q.name, q.exception())
    for q in queries:
        if q.isActive:
            q.stop()
    time.sleep(1)
    raise SystemExit(1)


if __name__ == "__main__":
    main()
