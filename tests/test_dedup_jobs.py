"""Bỏ trùng theo luật WM (spark-jobs/dedup_jobs.py): kết quả phải giống hệt bước 2–3 của tinix/clean.py.

So với một bản sao nguyên văn hai bước đó (pandas, như WM chạy) trên dữ liệu có đủ các ca: trùng y hệt khác hoa/thường
và khoảng trắng, trùng mẫu qua nhiều năm, mô tả ngắn, chuỗi trùng y hệt rồi trùng mẫu, nguồn không áp luật. Có bản
clone WM (JOBLENS_WM_LIB_DIR hoặc ../Web-mining-joblens) thì dùng hàm nfc/low thật của WM.
"""

from __future__ import annotations

import os
import re
import sys
import unicodedata
from pathlib import Path

import pandas as pd
import pytest

import dedup_jobs as D

ROOT = Path(__file__).resolve().parents[1]
LONG = "Mô tả công việc đủ dài để xét trùng mẫu. " * 4  # > 100 ký tự


def _wm_dir() -> Path | None:
    for d in (os.environ.get("JOBLENS_WM_LIB_DIR"), ROOT.parent / "Web-mining-joblens"):
        if d and (Path(d) / "tinix" / "clean.py").exists():
            return Path(d)
    return None


def wm_text_functions():
    """nfc/low của WM nếu có mã WM; không thì bản sao nguyên văn (tinix/clean.py @ WM_LIB_REF)."""
    d = _wm_dir()
    if d is not None:
        sys.path.insert(0, str(d))
        try:
            from tinix.clean import low, nfc

            return nfc, low
        except ImportError:
            pass
        finally:
            sys.path.remove(str(d))

    def nfc(s: pd.Series) -> pd.Series:
        return (
            s.fillna("")
            .astype(str)
            .map(lambda t: re.sub(r"\s+", " ", unicodedata.normalize("NFC", t)).strip())
        )

    def low(s: pd.Series) -> pd.Series:
        return s.str.lower()

    return nfc, low


NFC, LOW = wm_text_functions()

# (source, id, year, title, company, description, requirements)
ROWS = [
    # nhóm A – trùng y hệt (khác hoa/thường, khoảng trắng, yêu cầu): giữ id nhỏ nhất (10)
    ("tinix", "10", 2022, "Kế toán", "Cty A", LONG, "Excel"),
    ("tinix", "11", 2023, "KẾ TOÁN", "cty  a", LONG.upper(), "MISA"),
    # nhóm B – trùng mẫu mô tả + yêu cầu qua ba năm: giữ năm mới nhất (22, 2025)
    ("tinix", "20", 2022, "Sale 1", "Cty B", LONG + "B", "Giao tiếp"),
    ("tinix", "21", 2024, "Sale 2", "Cty C", LONG + "B", "Giao tiếp"),
    ("tinix", "22", 2025, "Sale 3", "Cty D", LONG + "B", "giao  tiếp"),
    # mô tả < 100 ký tự: không xét trùng mẫu → hai tin riêng
    ("tinix", "30", 2024, "Bảo vệ 1", "Cty E", "Ngắn", "Không"),
    ("tinix", "31", 2025, "Bảo vệ 2", "Cty F", "Ngắn", "Không"),
    # chuỗi: 40 trùng y hệt 41 (đại diện 40, năm 2022); 40 trùng mẫu 42 (năm 2024) → cả ba về 42
    ("tinix", "40", 2022, "Kho", "Cty G", LONG + "K", "Xe nâng"),
    ("tinix", "41", 2026, "kho", "CTY G", LONG + "K", "khác"),
    ("tinix", "42", 2024, "Thủ kho", "Cty H", LONG + "K", "Xe nâng"),
    # cùng năm khi trùng mẫu: giữ id nhỏ hơn (thứ tự file)
    ("tinix", "50", 2025, "IT 1", "Cty I", LONG + "I", "Python"),
    ("tinix", "51", 2025, "IT 2", "Cty J", LONG + "I", "Python"),
    # nguồn khác: không áp luật dù trùng y hệt
    ("vietjobs", "v1", 2026, "Kế toán", "Cty A", LONG, "Excel"),
    ("vietjobs", "v2", 2026, "Kế toán", "Cty A", LONG, "Excel"),
]


def wm_reference_kept(rows) -> set[str]:
    """Bước 2–3 của tinix/clean.py, chép nguyên logic (file theo thứ tự id)."""
    df = pd.DataFrame(
        [r for r in rows if r[0] == "tinix"],
        columns=[
            "source",
            "id",
            "year",
            "job_title",
            "company_name",
            "job_description",
            "requirements",
        ],
    )
    df["sort_id"] = df["id"].astype(int)
    df = df.sort_values("sort_id").reset_index(drop=True)
    for c in ("job_title", "company_name", "job_description", "requirements"):
        df[c] = NFC(df[c])
    df = df[
        ~(
            LOW(df.job_title)
            + "|"
            + LOW(df.company_name)
            + "|"
            + LOW(df.job_description)
        ).duplicated()
    ]
    df = df.sort_values("year", ascending=False, kind="stable")
    tpl = LOW(df.job_description) + "|" + LOW(df.requirements)
    df = df[~(tpl.duplicated() & (df.job_description.str.len() >= 100))]
    return set(df["id"])


def test_wm_keys_short_description_has_no_template_key():
    pdf = pd.DataFrame(
        {
            "title": ["A", "A"],
            "company_name": ["B", "b"],
            "description": ["ngắn", LONG],
            "requirements": ["x", None],
        }
    )
    full, tpl = D.wm_keys(pdf, NFC, LOW)
    assert full.iloc[0] != full.iloc[1]
    assert (
        tpl.iloc[0] is None and isinstance(tpl.iloc[1], str) and len(tpl.iloc[1]) == 40
    )


def test_order_key_numeric_first():
    assert D.order_key("42") == 42 and D.order_key("abc") == sys.maxsize


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (
        SparkSession.builder.master("local[1]")
        .appName("test-dedup")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    yield s
    s.stop()


def _groups(spark, rows):
    pdf = pd.DataFrame(
        rows,
        columns=[
            "source",
            "source_job_id",
            "year",
            "title",
            "company_name",
            "description",
            "requirements",
        ],
    )
    pdf["job_uid"] = pdf["source"] + ":" + pdf["source_job_id"]
    full, tpl = D.wm_keys(pdf, NFC, LOW)
    keys = pd.DataFrame(
        {
            "job_uid": pdf["job_uid"],
            "source": pdf["source"],
            "year": pdf["year"].astype("int32"),
            "order_key": pdf["source_job_id"].map(D.order_key).astype("int64"),
            "full_key": pd.Series(
                [
                    k if src == "tinix" else None
                    for k, src in zip(full, pdf["source"], strict=True)
                ],
                dtype=object,
            ),
            "tpl_key": pd.Series(
                [
                    k if src == "tinix" else None
                    for k, src in zip(tpl, pdf["source"], strict=True)
                ],
                dtype=object,
            ),
        }
    )
    out = D.dedup_groups(spark.createDataFrame(keys, D.KEYS_SCHEMA)).collect()
    return {r["job_uid"]: (r["dup_group_id"], r["score"]) for r in out}


def test_same_representatives_as_wm_clean(spark):
    g = _groups(spark, ROWS)
    reps = {
        uid.split(":", 1)[1]
        for uid, (grp, _) in g.items()
        if uid == grp and uid.startswith("tinix:")
    }
    assert reps == wm_reference_kept(ROWS)


def test_groups_follow_wm_order(spark):
    g = _groups(spark, ROWS)
    grp = {uid: v[0] for uid, v in g.items()}
    assert grp["tinix:11"] == "tinix:10"
    assert grp["tinix:20"] == grp["tinix:21"] == grp["tinix:22"] == "tinix:22"
    assert grp["tinix:30"] == "tinix:30" and grp["tinix:31"] == "tinix:31"
    assert grp["tinix:40"] == grp["tinix:41"] == grp["tinix:42"] == "tinix:42"
    assert grp["tinix:51"] == "tinix:50"
    assert grp["vietjobs:v1"] == "vietjobs:v1" and grp["vietjobs:v2"] == "vietjobs:v2"
    # mọi tin có đúng một dòng; điểm 1.0 cho tin bị gộp, null cho đại diện
    assert len(g) == len(ROWS)
    assert all((s is None) == (uid == grp_) for uid, (grp_, s) in g.items())
    assert {s for _, s in g.values() if s is not None} == {1.0}


def test_merge_sql_only_touches_changed_rows():
    sql = D.MERGE_SQL.format(table="lake.silver.job_dedup")
    assert "WHEN MATCHED AND NOT (t.dup_group_id <=> s.dup_group_id" in sql
    assert (
        "run_id" not in sql.split("THEN UPDATE")[0]
    )  # đổi run_id thôi thì không ghi lại dòng
    assert "WHEN NOT MATCHED BY SOURCE THEN DELETE" in sql


def test_keys_partition_keeps_none_not_nan(monkeypatch):
    """mapInPandas trả None thật cho mô tả ngắn – NaN sẽ thành chuỗi "nan" trong Spark và gộp mọi tin mô tả ngắn."""
    import types

    fake = types.ModuleType("tinix.clean")
    fake.nfc, fake.low = NFC, LOW
    monkeypatch.setitem(sys.modules, "tinix", types.ModuleType("tinix"))
    monkeypatch.setitem(sys.modules, "tinix.clean", fake)
    pdf = pd.DataFrame(
        [
            ("tinix:1", "tinix", "1", 2025, "A", "B", "ngắn", "x"),
            ("tinix:2", "tinix", "2", 2025, "A", "C", LONG, "y"),
        ],
        columns=[
            "job_uid",
            "source",
            "source_job_id",
            "year",
            "title",
            "company_name",
            "description",
            "requirements",
        ],
    )
    out = next(D._keys_partition(iter([pdf])))
    assert out["tpl_key"].iloc[0] is None and isinstance(out["tpl_key"].iloc[1], str)
    assert out["order_key"].tolist() == [1, 2]
