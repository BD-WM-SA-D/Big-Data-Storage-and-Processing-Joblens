"""gold.mart_salary_role_region bằng DuckDB (dịch từ SQL Trino như test_dbt_mining_marts.py).

Từ 11/12/2026 mart không dùng count(distinct job_uid) nữa (MarkDistinct của Trino vượt 600 MB với ~600 nghìn tin):
nhóm có chiều tỉnh đếm mọi dòng, nhóm 'ALL' theo tỉnh chỉ đếm dòng tỉnh đầu tiên của tin. Kiểm số đếm bằng
count(distinct) tính lại trực tiếp trên dữ liệu thử.
"""

from __future__ import annotations

import pytest

from test_dbt_mining_marts import render

duckdb = pytest.importorskip("duckdb")


@pytest.fixture()
def con():
    c = duckdb.connect()
    c.execute("SET TimeZone = 'UTC'")
    c.execute("CREATE SCHEMA silver; CREATE SCHEMA gold")
    c.execute(
        "CREATE TABLE silver.job_postings (job_uid VARCHAR, source VARCHAR, posted_date DATE, "
        "first_seen_ts TIMESTAMPTZ, category_source VARCHAR, level_code VARCHAR, location_codes VARCHAR[], "
        "salary_is_negotiable BOOLEAN, salary_min_vnd BIGINT, salary_max_vnd BIGINT)"
    )
    rows = []
    # 12 tin IT junior: 6 ở Hà Nội + TP.HCM (hai tỉnh), 6 chỉ Hà Nội; lương 10–21 triệu
    for i in range(12):
        locs = ["01", "79"] if i < 6 else ["01"]
        rows.append((f"j{i}", "tinix", None, "2025-01-01 00:00:00+00", "IT", "junior", locs, False,
                     (10 + i) * 10**6, (10 + i) * 10**6))  # fmt: skip
    rows.append(
        (
            "n1",
            "tinix",
            None,
            "2025-01-01 00:00:00+00",
            "IT",
            "junior",
            [],
            True,
            None,
            None,
        )
    )
    rows.append(
        (
            "s1",
            "synthetic",
            None,
            "2025-01-01 00:00:00+00",
            "IT",
            "junior",
            ["01"],
            False,
            1,
            1,
        )
    )
    c.executemany(
        "INSERT INTO silver.job_postings VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)", rows
    )
    c.execute(
        f"CREATE TABLE gold.mart_salary_role_region AS {render('mart_salary_role_region')}"
    )
    yield c
    c.close()


def count(con, cat, level, loc):
    return con.execute(
        "SELECT job_count, salary_median_vnd, negotiable_share FROM gold.mart_salary_role_region "
        "WHERE category_source = ? AND level_code = ? AND location_code = ?",
        [cat, level, loc],
    ).fetchone()


def test_job_count_matches_distinct_jobs(con):
    # theo tỉnh: Hà Nội 12 tin, TP.HCM 6, unknown 1 (tin không có tỉnh); 'ALL' tỉnh: 13 tin, không đếm trùng tin hai tỉnh
    assert count(con, "IT", "junior", "01")[0] == 12
    assert count(con, "IT", "junior", "79")[0] == 6
    assert count(con, "IT", "junior", "unknown")[0] == 1
    assert count(con, "IT", "junior", "ALL")[0] == 13
    assert count(con, "ALL", "ALL", "ALL")[0] == 13  # synthetic bị bỏ
    # mọi nhóm: khớp count(distinct job_uid) tính trực tiếp
    distinct_all = con.execute(
        "SELECT count(DISTINCT job_uid) FROM silver.job_postings WHERE source <> 'synthetic'"
    ).fetchone()[0]
    assert count(con, "ALL", "ALL", "ALL")[0] == distinct_all


def test_all_location_stats_count_each_job_once(con):
    # 'ALL' tỉnh: tỉ lệ thỏa thuận 1/13 (tin hai tỉnh không bị tính hai lần)
    _, median_all, neg_all = count(con, "IT", "junior", "ALL")
    assert neg_all == pytest.approx(1 / 13)
    # trung vị trên 12 tin có lương 10..21 triệu, mỗi tin một lần → khoảng 15–16 triệu (approx_percentile)
    assert 15 * 10**6 <= median_all <= 16 * 10**6
