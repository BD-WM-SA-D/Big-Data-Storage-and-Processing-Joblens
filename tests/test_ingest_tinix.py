"""Kiểm thử nạp Tinix (spark-jobs/ingest_tinix.py): dòng Tinix → message job_posting.v1, che PII, chọn năm, lô mapInPandas."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pytest
from joblens_contracts import job_uid, load_schema

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))
import normalize as N  # noqa: E402
import ingest_tinix as tinix  # noqa: E402

ROW = {
    "id": 123456,
    "year": 2024,
    "job_title": " Nhân viên Kế toán tổng hợp ",
    "company_name": "Công ty TNHH ABC",
    "salary": "10 - 15 triệu",
    "location": "Tầng 5, 12 Duy Tân, Cầu Giấy, Hà Nội; Quận 1, Hồ Chí Minh",
    "experience_level": "2 năm",
    "job_position": "Nhân viên",
    "job_type": "Toàn thời gian",
    "job_industry": "Kế toán / Kiểm toán / Tài chính",
    "job_description": "Lập báo cáo thuế - Sử dụng MISA. Liên hệ 0912 345 678 hoặc hr.abc@gmail.com",
    "requirements": "Thành thạo Excel",
    "benefits": "Lương tháng 13 - Bảo hiểm đầy đủ",
}


def test_message_fields_and_year_start_crawl_ts():
    m = tinix.to_message(ROW)
    assert (
        m["source"] == "tinix" and m["source_job_id"] == "123456" and m["url"] is None
    )
    assert (
        m["crawl_ts"] == "2024-01-01T00:00:00Z"
    )  # Tinix chỉ có năm: đường lô lấy đầu năm
    p = m["payload"]
    assert p["title"] == "Nhân viên Kế toán tổng hợp" and p["category"] == "Kế toán"
    assert p["locations"] == [
        "Tầng 5, 12 Duy Tân, Cầu Giấy, Hà Nội",
        "Quận 1, Hồ Chí Minh",
    ]
    assert p["date_posted"] is None and p["skill_tags"] == []
    # job_uid khớp với WM: sha1("tinix:<id>")
    assert job_uid("tinix", m["source_job_id"]) == job_uid("tinix", "123456")


def test_pii_masked_salary_untouched():
    p = tinix.to_message(ROW)["payload"]
    assert "0912" not in p["description"] and "@" not in p["description"]
    assert "<PHONE>" in p["description"] and "<EMAIL>" in p["description"]
    assert tinix.mask_pii(
        "Lương 8.000.000 - 10.000.000 VNĐ, 0 - 2 năm, hotline +84 28 3812 3456"
    ) == ("Lương 8.000.000 - 10.000.000 VNĐ, 0 - 2 năm, hotline <PHONE>")


def test_content_hash_ignores_crawl_ts_and_live_ts():
    a = tinix.to_message(ROW)
    b = tinix.to_message(ROW, "2026-12-07T10:00:00Z")
    assert (
        a["content_hash"] == b["content_hash"]
        and b["crawl_ts"] == "2026-12-07T10:00:00Z"
    )


@pytest.mark.parametrize(
    ("value", "want"),
    [("Chưa xác định", None), ("Khác / IT", None), ("", None), (None, None), (float("nan"), None),
     ("Bán lẻ / Hàng tiêu dùng", "Bán lẻ")],
)  # fmt: skip
def test_primary_industry(value, want):
    assert tinix.primary_industry(value) == want


def test_parse_years():
    assert tinix.parse_years("2022-2025") == (2022, 2023, 2024, 2025)
    assert tinix.parse_years("2026, 2024") == (2024, 2026)


def test_message_valid_for_contract_and_normalizes():
    schema = load_schema("job_posting.v1")
    if "tinix" not in schema["properties"]["source"]["enum"]:
        pytest.skip(
            "joblens-contracts đã cài chưa có source = tinix (job_posting.v1 1.4.0 – PR joblens chưa merge)"
        )
    jsonschema = pytest.importorskip("jsonschema")
    msg = tinix.to_message(ROW)
    jsonschema.Draft202012Validator(schema).validate(msg)
    norm = N.normalize_payload(msg["payload"])
    assert norm["salary_min_vnd"] == 10_000_000 and norm["salary_max_vnd"] == 15_000_000
    assert set(norm["location_codes"]) >= {"01"}  # Hà Nội


def test_messages_udf_builds_kafka_like_rows():
    pd = pytest.importorskip("pandas")
    rows = [ROW, {**ROW, "id": 7, "year": 2025, "benefits": None}]
    out = list(tinix._messages_udf(iter([pd.DataFrame(rows)])))[0]
    assert list(out["offset"]) == [123456, 7] and set(out["topic"]) == {
        "backfill.tinix"
    }
    assert out["key"][1] == b"7"
    m = json.loads(out["value"][1])
    assert m["crawl_ts"] == "2025-01-01T00:00:00Z" and m["payload"]["benefits"] is None


def test_row_groups_are_read_per_task_from_parquet(tmp_path):
    """Đường lô không dùng S3A: chia việc theo (file, row group), mỗi task đọc row group của mình bằng Arrow."""
    pd = pytest.importorskip("pandas")
    pq = pytest.importorskip("pyarrow.parquet")
    pa = pytest.importorskip("pyarrow")
    rows = [
        {
            **ROW,
            "id": i,
            "year": 2021 + i % 6,
            "job_title": "" if i == 7 else f"Tin {i}",
        }
        for i in range(60)
    ]
    pq.write_table(
        pa.Table.from_pylist(rows), tmp_path / "part-000.parquet", row_group_size=25
    )
    parts = tinix.list_row_groups(str(tmp_path))
    assert [rg for _, rg in parts] == [0, 1, 2]
    run = tinix._read_messages(str(tmp_path), [2022, 2023, 2024, 2025])
    tasks = pd.DataFrame(
        {"path": [p for p, _ in parts], "row_group": [rg for _, rg in parts]}
    )
    out = pd.concat(list(run(iter([tasks]))))
    want = sorted(r["id"] for r in rows if 2022 <= r["year"] <= 2025 and r["job_title"])
    assert (
        sorted(out["offset"]) == want
    )  # đủ, không trùng giữa các row group, bỏ tin không tiêu đề
    limited = pd.concat(
        list(tinix._read_messages(str(tmp_path), [2022], limit=3)(iter([tasks])))
    )
    assert len(limited) <= 3 * len(parts)


def test_count_without_title_counts_blank_titles(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq

    pq.write_table(
        pa.table(
            {
                "year": [2024, 2024, 2025, 2024],
                "job_title": ["Kế toán", "  ", None, "Sale"],
            }
        ),
        tmp_path / "part-000.parquet",
    )
    assert tinix.count_without_title(str(tmp_path), [2024]) == 1
    assert tinix.count_without_title(str(tmp_path), [2024, 2025]) == 2


def test_read_live_orders_by_id_skips_blank_titles_and_limits(tmp_path):
    """Đường luồng: chọn tin theo id qua nhiều row group, bỏ tin không tiêu đề, cắt limit SAU khi bỏ."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    cols = {c: [] for c in tinix.COLUMNS}
    for i, (year, title) in enumerate(
        [(2026, "C"), (2025, "x"), (2026, " "), (2026, "A"), (2026, "B"), (2026, "D")]
    ):
        for c in tinix.COLUMNS:
            cols[c].append(None)
        cols["id"][-1] = [5, 1, 2, 3, 4, 6][i]
        cols["year"][-1] = year
        cols["job_title"][-1] = title
    pq.write_table(pa.table(cols), tmp_path / "part-000.parquet", row_group_size=2)
    rows = tinix.read_live(str(tmp_path), [2026], limit=3)
    assert [(r["id"], r["job_title"]) for r in rows] == [(3, "A"), (4, "B"), (5, "C")]
    assert [r["id"] for r in tinix.read_live(str(tmp_path), [2026])] == [3, 4, 5, 6]
