"""Kiểm thử thí nghiệm bucketing (spark-jobs/bench_bucketing.py) trên dữ liệu nhỏ, Spark cục bộ không có Iceberg:
chỉ kiểm phần đếm kế hoạch, đo shuffle và việc hai cấu hình cho cùng kết quả."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

import bench_bucketing as B


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    return (
        SparkSession.builder.master("local[2]")
        .appName("test-bench-bucketing")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )


@pytest.fixture(scope="module")
def views(spark):
    # j0 không có cấp bậc: dữ liệu thật có level_code NULL (lỗi sắp xếp None với chuỗi lần chạy đầu trên cụm 14/12)
    jobs = [
        (f"j{i}", None if i == 0 else "junior" if i % 2 else "senior")
        for i in range(40)
    ]
    snap = [
        (f"j{i}", date(2026, 12, 1) + timedelta(days=d))
        for i in range(40)
        for d in range(i % 5 + 1)
    ]
    spark.createDataFrame(
        jobs, "job_uid string, level_code string"
    ).createOrReplaceTempView("t_jobs")
    spark.createDataFrame(
        snap, "job_uid string, snapshot_date date"
    ).createOrReplaceTempView("t_snap")
    return "t_jobs", "t_snap"


def test_key_exchanges_counts_only_join_key():
    plan = (
        "+- Exchange hashpartitioning(level_code#3, 4)\n"
        "   +- SortMergeJoin [job_uid#1], [job_uid#7]\n"
        "      :- Exchange hashpartitioning(job_uid#1, 4)\n"
        "      +- Exchange hashpartitioning(job_uid#7, 4)\n"
    )
    assert B.key_exchanges(plan) == 2
    assert B.has_sort_merge_join(plan)
    assert (
        B.key_exchanges("BatchScan lake.lab.spj_jobs\nSortMergeJoin [job_uid#1]") == 0
    )


def test_shuffle_write_bytes_sums_stages():
    assert (
        B.shuffle_write_bytes(
            [{"shuffleWriteBytes": 100}, {"shuffleWriteBytes": None}, {}]
        )
        == 100
    )


def test_configs_give_same_result_and_shuffle_plan(spark, views):
    results = [B.run_config(spark, c, *views, repeat=1) for c in B.CONFIGS]
    assert B.same_results(results)
    shuffle = results[0]
    assert shuffle["config"] == "shuffle"
    assert (
        shuffle["sort_merge_join"] and shuffle["job_uid_exchanges"] == 2
    )  # không phải bảng Iceberg → vẫn shuffle
    assert shuffle["shuffle_write_mb"] is None  # UI tắt trong test
    # junior: j1,j3,... (20 tin); số ngày = i % 5 + 1
    by_level = {r[0]: r for r in shuffle["_result"]}
    assert (
        by_level["junior"][1] == 20
        and by_level["senior"][1] == 19
        and by_level[None][1] == 1
    )
    assert shuffle["_result"][-1][0] is None  # NULL xếp cuối
    assert "| spj |" in B.table_md(results)


def test_drop_tables_never_raises(spark):
    """Lỗi dọn bảng lab chỉ được cảnh báo: lượt chạy 14/12 mất kết quả vì DROP … PURGE ném lỗi sau khi đo xong."""
    failed = B.drop_tables(spark, ["no_such_catalog.lab.t", "t_missing_but_if_exists"])
    assert failed == ["no_such_catalog.lab.t"]
