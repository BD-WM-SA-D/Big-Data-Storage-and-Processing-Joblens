"""Kiểm thử job ghép cảnh báo việc làm (spark-jobs/stream_job_alerts.py) bằng Spark local: đăng ký hiệu lực từ topic
compacted, luật ghép, message ra đúng hợp đồng job_match.v1 của repo joblens, và chạy trên luồng thật (file source)."""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import jsonschema
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))
from joblens_contracts import fixture_path, job_uid, load_schema  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql import functions as F  # noqa: E402

import stream_job_alerts as A  # noqa: E402

KAFKA_COLS = "key string, value string, topic string, partition int, offset long"


@pytest.fixture(scope="module")
def spark():
    s = (
        SparkSession.builder.master("local[2]")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield s


def job(
    i,
    title,
    place="hà nội",
    salary="15 - 25 triệu",
    skills=None,
    desc=None,
    url=None,
    offset=None,
):
    m = {
        "schema_version": "job_posting.v1",
        "source": "synthetic",
        "source_job_id": str(i),
        "url": url,
        "crawl_ts": "2026-12-16T07:00:00.000Z",
        "lastmod": None,
        "content_hash": "h" * 64,
        "raw_html_uri": None,
        "payload": {
            "title": title,
            "company_name": "Công ty Mẫu",
            "locations": [place],
            "salary_text": salary,
            "skill_tags": skills or [],
            "description": desc,
        },
    }
    return {
        "key": str(i),
        "value": json.dumps(m, ensure_ascii=False),
        "topic": "jobs.raw.synthetic.v1",
        "partition": 0,
        "offset": i if offset is None else offset,
    }


def sub(
    sid, user="u1", action="upsert", ts="2026-12-16T06:00:00Z", offset=0, **criteria
):
    m = {
        "schema_version": "alert_subscription.v1",
        "subscription_id": sid,
        "user_id": user,
        "action": action,
        "updated_ts": ts,
    }
    if action == "upsert":
        m["criteria"] = criteria
    return {
        "key": sid,
        "value": json.dumps(m, ensure_ascii=False),
        "topic": A.SUB_TOPIC,
        "partition": 0,
        "offset": offset,
    }


def kdf(spark, rows):
    return spark.createDataFrame(rows, KAFKA_COLS)


def pairs(spark, jobs, subs):
    out = A.match(
        A.new_jobs(kdf(spark, jobs)), A.latest_subscriptions(kdf(spark, subs))
    )
    return {(r.subscription_id, r.job_uid) for r in out.collect()}


def uid(i):
    return job_uid("synthetic", str(i))


def test_latest_subscriptions_keeps_newest_and_drops_deleted(spark):
    rows = [
        sub("s1", keywords=["java"], ts="2026-12-16T06:00:00Z", offset=0),
        sub("s1", keywords=["python"], ts="2026-12-16T06:05:00Z", offset=1),
        sub("s2", keywords=["sql"], offset=2),
        sub("s2", action="delete", ts="2026-12-16T06:10:00Z", offset=3),
        {
            "key": "x",
            "value": "{hỏng",
            "topic": A.SUB_TOPIC,
            "partition": 0,
            "offset": 4,
        },
    ]
    got = {
        r.subscription_id: r for r in A.latest_subscriptions(kdf(spark, rows)).collect()
    }
    assert set(got) == {"s1"}
    assert got["s1"].kw == ["python"]


def test_fixture_from_joblens(spark):
    rows = [
        {
            "key": m["subscription_id"],
            "value": json.dumps(m),
            "topic": A.SUB_TOPIC,
            "partition": 0,
            "offset": i,
        }
        for i, m in enumerate(
            json.loads(fixture_path("alert_subscription.v1").read_text())
        )
    ]
    got = A.latest_subscriptions(kdf(spark, rows)).collect()
    assert [r.subscription_id for r in got] == ["sub-001"]  # sub-002 là delete
    jobs = [
        job(1, "Lập trình viên Python", place="hà nội", salary="15 - 20 triệu"),
        job(2, "Lập trình viên Python", place="hồ chí minh", salary="15 - 20 triệu"),
        job(3, "Lập trình viên Python", place="hà nội", salary="8 - 10 triệu"),
    ]
    assert pairs(spark, jobs, rows) == {("sub-001", uid(1))}


def test_keyword_ignores_diacritics_and_case_but_needs_whole_word(spark):
    jobs = [
        job(1, "KẾ TOÁN tổng hợp"),
        job(2, "Nhân viên kinh doanh", desc="Hỗ trợ phòng kế toán khi cần"),
        job(3, "Nhân viên kế toán viên"),
        job(4, "Kỹ sư Pythonista"),
        job(5, "Kỹ sư phần mềm", skills=["Python", "SQL"]),
    ]
    subs = [sub("kt", keywords=["kế toán"]), sub("py", keywords=["python"])]
    got = pairs(spark, jobs, subs)
    assert {(s, j) for s, j in got if s == "kt"} == {
        ("kt", uid(1)),
        ("kt", uid(2)),
        ("kt", uid(3)),
    }
    assert {(s, j) for s, j in got if s == "py"} == {
        ("py", uid(5))
    }  # "Pythonista" không phải từ "python"


def test_all_criteria_must_hold(spark):
    jobs = [
        job(1, "Kế toán", place="hà nội", salary="15 - 25 triệu"),
        job(2, "Kế toán", place="đà nẵng", salary="15 - 25 triệu"),
        job(3, "Kế toán", place="hà nội", salary="Thỏa thuận"),
        job(4, "Bán hàng", place="hà nội", salary="15 - 25 triệu"),
        job(5, "Kế toán", place="hà nội", salary="Tới 20 triệu"),
    ]
    subs = [
        sub(
            "s",
            keywords=["ke toan"],
            location_codes=["01", "79"],
            salary_min_vnd=18_000_000,
        )
    ]
    # tin 3 thỏa thuận lương → không đạt điều kiện lương; tin 5 chỉ có mức trên 20 triệu ≥ 18 triệu → đạt
    assert pairs(spark, jobs, subs) == {("s", uid(1)), ("s", uid(5))}


def test_skill_ids_and_empty_criteria(spark):
    jobs = [
        job(1, "Kỹ sư dữ liệu", skills=["Apache Spark", "SQL"]),
        job(2, "Kỹ sư dữ liệu", skills=["Excel"]),
    ]
    subs = [
        sub("sk", skill_ids=["apache spark"]),
        sub("empty"),
        sub("loc-only", location_codes=["01"]),
    ]
    assert pairs(spark, jobs, subs) == {
        ("sk", uid(1)),
        ("loc-only", uid(1)),
        ("loc-only", uid(2)),
    }


def test_messages_follow_contract(spark):
    jobs = [
        job(1, "Kế toán", url="https://example.com/viec-lam/1"),
        job(
            1, "Kế toán", url="https://example.com/viec-lam/1", offset=9
        ),  # crawl lại trong cùng batch
    ]
    subs = [sub("s1", user="u-9", keywords=["ke toan"], location_codes=["01"])]
    ts = F.lit(datetime(2026, 12, 16, 7, 0, 5, tzinfo=timezone.utc)).cast("timestamp")
    out = A.to_messages(
        A.match(A.new_jobs(kdf(spark, jobs)), A.latest_subscriptions(kdf(spark, subs))),
        ts,
    ).collect()
    assert len(out) == 1
    schema = load_schema("job_match.v1")
    msg = json.loads(out[0].value)
    jsonschema.validate(msg, schema, format_checker=jsonschema.FormatChecker())
    assert out[0].key == "u-9"
    assert msg["match_id"] == hashlib.sha1(f"s1:{uid(1)}".encode()).hexdigest()
    assert msg["job_uid"] == uid(1)
    assert (
        msg["job_crawl_ts"] == "2026-12-16T07:00:00.000Z"
        and msg["matched_ts"] == "2026-12-16T07:00:05.000Z"
    )
    assert msg["url"] == "https://example.com/viec-lam/1"
    assert msg["matched_on"] == {
        "keywords": ["ke toan"],
        "skill_ids": [],
        "location_codes": ["01"],
    }


def test_mongo_documents(spark):
    jobs = [job(1, "Kế toán")]
    subs = [sub("s1", user="u-9", keywords=["ke toan"], location_codes=["01"])]
    ts = F.lit(datetime(2026, 12, 16, 7, 0, 5, tzinfo=timezone.utc)).cast("timestamp")
    vals = [
        r.value
        for r in A.to_messages(
            A.match(
                A.new_jobs(kdf(spark, jobs)), A.latest_subscriptions(kdf(spark, subs))
            ),
            ts,
        ).collect()
    ]
    (doc,) = A.to_documents(vals, batch_id=7)
    assert doc["_id"] == hashlib.sha1(f"s1:{uid(1)}".encode()).hexdigest()
    assert (
        doc["matched_on"] == "ke toan, 01"
        and doc["delay_s"] == 5.0
        and doc["batch_id"] == 7
    )
    (named,) = A.to_documents(vals, batch_id=7, names=A.province_names())
    assert named["matched_on"] == "ke toan, Hà Nội"
    assert doc["matched_ts"].tzinfo is not None
    assert {n for n, _ in A.TRINO_FIELDS} == set(doc)


def test_streaming_batches(spark, tmp_path):
    """Chạy trên luồng thật: file source thay cho Kafka, foreachBatch ghép với bảng đăng ký tĩnh."""
    src = tmp_path / "in"
    src.mkdir()
    subs = A.latest_subscriptions(kdf(spark, [sub("s1", keywords=["python"])]))
    got: list[str] = []

    def write(batch, batch_id):
        got.extend(
            json.loads(r.value)["job_uid"]
            for r in A.to_messages(A.match(batch, subs)).collect()
        )

    stream = (
        spark.readStream.schema(KAFKA_COLS)
        .json(str(src))
        .transform(A.new_jobs)
        .writeStream.foreachBatch(write)
        .option("checkpointLocation", str(tmp_path / "ckpt"))
        .trigger(availableNow=True)
    )
    (src / "1.json").write_text(
        json.dumps(job(1, "Python dev")) + "\n" + json.dumps(job(2, "Java dev")) + "\n"
    )
    stream.start().awaitTermination()
    (src / "2.json").write_text(json.dumps(job(3, "Senior Python")) + "\n")
    stream.start().awaitTermination()
    assert got == [uid(1), uid(3)]  # lần chạy thứ hai chỉ đọc file mới (checkpoint)
