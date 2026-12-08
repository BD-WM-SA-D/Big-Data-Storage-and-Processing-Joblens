"""Kiểm thử enrich_jobs: dòng silver.job_skills / job_benefits đúng contract, span khớp văn bản silver.

Phần dùng thư viện WM thật chạy khi có bản clone WM (biến JOBLENS_WM_LIB_DIR hoặc ../Web-mining-joblens, cùng commit
WM_LIB_REF) – không có thì bỏ qua; phần còn lại dùng bộ trích giả nên chạy được ở mọi máy.
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))
import enrich_jobs as E  # noqa: E402


@dataclass(frozen=True)
class Skill:
    skill_id: str


def fake_extract(text: str):
    out = []
    for word, sid in (("Python", "joblens:python"), ("SQL", "joblens:sql")):
        i = text.find(word)
        while i >= 0:
            out.append((i, i + len(word), word, Skill(sid)))
            i = text.find(word, i + 1)
    return out


def contract_columns(table: str) -> list[str]:
    from joblens_contracts import load_table_contract

    return [c["name"] for c in load_table_contract(table)["columns"]]


def test_skill_rows_spans_point_into_silver_text_and_match_contract():
    fields = {
        "description": "Dùng Python, SQL và Python",
        "requirements": None,
        "skill_tags": ["SQL"],
    }
    rows = E.skill_rows("u1", fields, fake_extract, "wm@abc", "run1")
    assert [(r["skill_id"], r["field"], r["span_start"]) for r in rows] == [
        ("joblens:python", "description", 5),
        ("joblens:python", "description", 20),
        ("joblens:sql", "description", 13),
        ("joblens:sql", "skill_tags", 0),
    ]
    for r in rows[:3]:
        assert (
            fields["description"][r["span_start"] : r["span_end"]] == r["surface_form"]
        )
    assert list(rows[0]) == contract_columns("silver.job_skills")
    assert E.SKILLS_SCHEMA.replace(" string", "").replace(" int", "").replace(
        " double", ""
    ).split(", ") == list(rows[0])


def test_benefit_rows_index_sentences_and_mask():
    def sents(t):
        return [s.strip() for s in t.split(".") if s.strip()]

    def pred(s):
        if "Bảo hiểm" in s:
            return {"bao_hiem"}
        return {"luong", "thuong"} if "13" in s else set()

    def mask(s):  # luật chạy trên câu đã che, câu lưu cũng đã che
        return s.replace("0912", "<PHONE>")

    rows = E.benefit_rows(
        "u1", "Bảo hiểm 0912. Học hỏi. Tháng 13", sents, pred, mask, "v", "r"
    )
    assert [
        (r["sentence_index"], r["benefit_group"], r["sentence_text"]) for r in rows
    ] == [
        (0, "bao_hiem", "Bảo hiểm <PHONE>"),
        (2, "luong", "Tháng 13"),
        (2, "thuong", "Tháng 13"),
    ]
    assert list(rows[0]) == contract_columns("silver.job_benefits")
    assert E.benefit_rows("u1", None, sents, pred, mask, "v", "r") == []


def _wm_dir() -> Path | None:
    for d in (os.environ.get("JOBLENS_WM_LIB_DIR"), ROOT.parent / "Web-mining-joblens"):
        if (
            d
            and (Path(d) / "service" / "skills.py").exists()
            and (Path(d) / "ie" / "dai_ngo_rules.py").exists()
        ):
            return Path(d)
    return None


@pytest.mark.skipif(
    _wm_dir() is None, reason="không có bản clone thư viện WM (JOBLENS_WM_LIB_DIR)"
)
def test_real_wm_library_on_tinix_like_job(monkeypatch):
    pytest.importorskip("pandas")
    monkeypatch.syspath_prepend(str(_wm_dir()))
    E._WM.clear()
    wm = E.wm_library()
    desc = "Phát triển API bằng Python - Thiết kế cơ sở dữ liệu PostgreSQL"
    skills = E.skill_rows("u", {"description": desc}, wm["extract"], "v", "r")
    labels = {desc[r["span_start"] : r["span_end"]] for r in skills}
    assert "Python" in labels and "PostgreSQL" in labels
    ben = "Lương tháng 13 - Đóng bảo hiểm xã hội đầy đủ theo quy định - Laptop làm việc"
    groups = {
        r["benefit_group"]
        for r in E.benefit_rows(
            "u", ben, wm["sentences"], wm["predict"], wm["mask"], "v", "r"
        )
    }
    assert {"thuong", "bao_hiem", "thiet_bi"} <= groups
    E._WM.clear()


def test_spark_partition_functions_yield_frames_with_schema_columns(monkeypatch):
    pd = pytest.importorskip("pandas")
    monkeypatch.setattr(
        E, "wm_library",
        lambda: {"extract": fake_extract, "sentences": lambda t: [t], "predict": lambda s: {"luong"}, "mask": str},
    )  # fmt: skip
    df = pd.DataFrame(
        {"job_uid": ["a", "b"], "description": ["Python", None], "requirements": [None, "SQL"],
         "skill_tags": [None, ["Python"]], "benefits": ["Lương cao", ""]}
    )  # fmt: skip
    sk = next(
        E._skills_partition("v", "r")(
            iter([df[["job_uid", "description", "requirements", "skill_tags"]]])
        )
    )
    assert list(sk.columns) == contract_columns("silver.job_skills") and len(sk) == 3
    bn = next(E._benefits_partition("v", "r")(iter([df[["job_uid", "benefits"]]])))
    assert list(bn.columns) == contract_columns("silver.job_benefits") and list(
        bn["job_uid"]
    ) == ["a"]


def test_contract_file_is_yaml():  # giữ yaml làm phụ thuộc rõ ràng của bộ test này
    assert yaml.safe_load("a: 1") == {"a": 1}


class _Recorder:
    """Giả SparkSession/DataFrame: ghi lại lệnh SQL và cách ghi bảng."""

    def __init__(self):
        self.calls: list[str] = []

    def sql(self, q):
        self.calls.append(q.split()[0])

    def writeTo(self, table):
        return self

    def append(self):
        self.calls.append("APPEND")


def test_write_without_replace_all_deletes_only_processed_jobs():
    pytest.importorskip("pyspark")
    r = _Recorder()
    E.write(r, r, "lake.silver.job_skills", False)
    assert r.calls == ["DELETE", "APPEND"]


def test_sources_filter_never_replaces_whole_table():
    """--sources tinix (không --changed-since) từng thay cả bảng → mất kỹ năng của VietJobs/TopCV (2026-12-08)."""
    src = Path(E.__file__).read_text(encoding="utf-8")
    assert "replace_all = not changed and not args.sources" in src
