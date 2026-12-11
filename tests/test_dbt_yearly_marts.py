"""Kiểm thử hai mart theo năm trên Tinix (mart_skill_demand_yearly, mart_benefit_share_yearly) bằng DuckDB – model
dịch từ SQL Trino bằng sqlglot (cùng cách với test_dbt_mining_marts.py). Khoảng tin cậy so với công thức Wilson /
Newcombe viết lại bằng Python."""

from __future__ import annotations

import math

import pytest

from test_dbt_mining_marts import render

duckdb = pytest.importorskip("duckdb")
Z = 1.959964


def wilson(x: int, n: int) -> tuple[float, float]:
    p = x / n
    c = (p + Z * Z / (2 * n)) / (1 + Z * Z / n)
    h = Z * math.sqrt(p * (1 - p) / n + Z * Z / (4 * n * n)) / (1 + Z * Z / n)
    return c - h, c + h


@pytest.fixture()
def con():
    c = duckdb.connect()
    c.execute("SET TimeZone = 'UTC'")
    c.execute("SET lambda_syntax = 'ENABLE_SINGLE_ARROW'")
    c.execute("CREATE SCHEMA silver; CREATE SCHEMA gold")
    # 2024: 100 tin IT, 40 có Python; 2025: 100 tin IT, 70 có Python, 1 có Go (năm trước không có Go → share trước = 0)
    # Kế toán 2025: 10 tin, 1 có Python. Một tin synthetic bị bỏ. Tin đường lô: first_seen_ts = 01/01 của năm.
    jobs, skills, benefits = [], [], []
    for year, n, n_py in ((2024, 100, 40), (2025, 100, 70)):
        for i in range(n):
            uid = f"t{year}-{i}"
            jobs.append(
                (
                    uid,
                    "tinix",
                    None,
                    f"{year}-01-01 00:00:00+00",
                    "IT",
                    "Bảo hiểm đầy đủ" if i < 50 else "",
                )
            )
            if i < n_py:
                skills.append((uid, "joblens:python"))
            if i < 50:
                benefits.append((uid, "bao_hiem", 0))
                benefits.append((uid, "bao_hiem", 1))  # nhắc hai câu – vẫn đếm một tin
    skills.append(("t2025-99", "joblens:go"))
    for i in range(10):
        jobs.append((f"k{i}", "tinix", None, "2025-01-01 00:00:00+00", "Kế toán", ""))
    skills.append(("k0", "joblens:python"))
    jobs.append(("s1", "synthetic", None, "2025-01-01 00:00:00+00", "IT", "x"))
    skills.append(("s1", "joblens:python"))
    # nguồn khác Tinix (VietJobs 2025) không vào mart theo năm (contract 0.2.1) – nếu lọt sẽ làm 71/110 thành 72/111
    jobs.append(("v1", "vietjobs", None, "2025-01-01 00:00:00+00", "IT", "Bảo hiểm"))
    skills.append(("v1", "joblens:python"))

    c.execute(
        "CREATE TABLE silver.job_postings (job_uid VARCHAR, source VARCHAR, posted_date DATE, "
        "first_seen_ts TIMESTAMPTZ, category_source VARCHAR, benefits VARCHAR)"
    )
    c.executemany("INSERT INTO silver.job_postings VALUES (?, ?, ?, ?, ?, ?)", jobs)
    c.execute(
        "CREATE TABLE silver.job_skills (job_uid VARCHAR, skill_id VARCHAR, surface_form VARCHAR)"
    )
    c.executemany("INSERT INTO silver.job_skills VALUES (?, ?, 'x')", skills)
    c.execute(
        "CREATE TABLE silver.job_benefits (job_uid VARCHAR, benefit_group VARCHAR, sentence_index INT)"
    )
    c.executemany("INSERT INTO silver.job_benefits VALUES (?, ?, ?)", benefits)
    # bỏ trùng: d1, d2 là bản trùng của t2025-0 (cùng có Python, quyền lợi) – không được đếm thêm; t2025-0 có dòng
    # đại diện, các tin khác không có dòng job_dedup (coi là đại diện)
    for uid in ("d1", "d2"):
        jobs_dup = (
            uid,
            "tinix",
            None,
            "2025-01-01 00:00:00+00",
            "IT",
            "Bảo hiểm đầy đủ",
        )
        c.execute("INSERT INTO silver.job_postings VALUES (?, ?, ?, ?, ?, ?)", jobs_dup)
        c.execute(
            "INSERT INTO silver.job_skills VALUES (?, 'joblens:python', 'x')", (uid,)
        )
        c.execute("INSERT INTO silver.job_benefits VALUES (?, 'bao_hiem', 0)", (uid,))
    c.execute("CREATE TABLE silver.job_dedup (job_uid VARCHAR, dup_group_id VARCHAR)")
    c.executemany(
        "INSERT INTO silver.job_dedup VALUES (?, 't2025-0')",
        [("t2025-0",), ("d1",), ("d2",)],
    )
    c.execute(
        "CREATE TABLE gold.dim_skill AS SELECT 'joblens:python' AS skill_id, 'Python' AS label"
    )
    for m in (
        "int_unique_jobs",
        "int_job_totals",
        "int_skill_job_counts",
        "int_benefit_job_counts",
        "mart_skill_demand_yearly",
        "mart_benefit_share_yearly",
    ):
        c.execute(f"CREATE TABLE gold.{m} AS {render(m)}")
    yield c
    c.close()


def row(con, sql: str):
    return con.execute(sql).fetchone()


def test_skill_share_wilson_and_significant_rise(con):
    r = row(
        con,
        "SELECT job_count, total_jobs, share, share_ci_low, share_ci_high, yoy_change, yoy_significant, skill_label "
        "FROM gold.mart_skill_demand_yearly WHERE year = 2025 AND skill_id = 'joblens:python' AND category_source = 'IT'",
    )
    lo, hi = wilson(70, 100)
    assert (
        r[:3] == (70, 100, 0.7)
        and r[3] == pytest.approx(lo)
        and r[4] == pytest.approx(hi)
    )
    assert r[5] == pytest.approx(30.0) and r[6] is True and r[7] == "Python"


def test_first_year_has_no_change_and_new_skill_compares_with_zero(con):
    first = row(
        con,
        "SELECT yoy_change, yoy_significant FROM gold.mart_skill_demand_yearly "
        "WHERE year = 2024 AND skill_id = 'joblens:python' AND category_source = 'IT'",
    )
    assert first == (None, None)
    go = row(
        con,
        "SELECT job_count, yoy_change, yoy_significant, skill_label FROM gold.mart_skill_demand_yearly "
        "WHERE year = 2025 AND skill_id = 'joblens:go' AND category_source = 'IT'",
    )
    # 1/100 so với 0/100: chênh 1 điểm % nhưng khoảng tin cậy chứa 0 → không gọi là tăng; nhãn lùi về skill_id
    assert go == (1, pytest.approx(1.0), False, "joblens:go")
    # năm không có tin (2023, 2026) không có dòng
    assert (
        row(
            con, "SELECT count(*) FROM gold.mart_skill_demand_yearly WHERE year = 2026"
        )[0]
        == 0
    )


def test_all_row_sums_categories_and_skips_synthetic(con):
    r = row(
        con,
        "SELECT job_count, total_jobs FROM gold.mart_skill_demand_yearly "
        "WHERE year = 2025 AND skill_id = 'joblens:python' AND category_source = 'ALL'",
    )
    assert r == (71, 110)
    assert (
        row(
            con,
            "SELECT count(*) FROM gold.mart_skill_demand_yearly WHERE job_count <= 0",
        )[0]
        == 0
    )


def test_benefit_share_counts_jobs_once_over_jobs_with_benefits_text(con):
    r = row(
        con,
        "SELECT job_count, total_jobs, share FROM gold.mart_benefit_share_yearly "
        "WHERE year = 2025 AND benefit_group = 'bao_hiem' AND category_source = 'IT'",
    )
    # 50 tin có câu bảo hiểm (mỗi tin hai câu) / 50 tin có trường quyền lợi → 1,0; tin rỗng không vào mẫu số
    assert r == (50, 50, 1.0)
    assert (
        row(
            con,
            "SELECT count(*) FROM gold.mart_benefit_share_yearly WHERE category_source = 'Kế toán'",
        )[0]
        == 0
    )


def test_duplicates_from_job_dedup_are_not_counted(con):
    """d1, d2 trùng t2025-0 (silver.job_dedup): số và mẫu số giữ nguyên như khi không có hai bản trùng."""
    assert row(
        con,
        "SELECT job_count, total_jobs FROM gold.mart_skill_demand_yearly "
        "WHERE year = 2025 AND skill_id = 'joblens:python' AND category_source = 'IT'",
    ) == (70, 100)
    assert row(
        con,
        "SELECT job_count, total_jobs FROM gold.mart_benefit_share_yearly "
        "WHERE year = 2025 AND benefit_group = 'bao_hiem' AND category_source = 'IT'",
    ) == (50, 50)
