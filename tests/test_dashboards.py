"""Dashboard Grafana (deploy/monitoring/dashboards): JSON hợp lệ, uid và id không trùng, ô không chồng nhau, chỉ dùng
nguồn dữ liệu đã khai báo, link giữa các dashboard và trang chủ trỏ tới dashboard có thật."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
DASH = ROOT / "deploy" / "monitoring" / "dashboards"
FILES = sorted(DASH.glob("*.json"))


def load(p: Path) -> dict:
    return json.loads(p.read_text(encoding="utf-8"))


def datasource_uids() -> set[str]:
    docs = list(
        yaml.safe_load_all(
            (ROOT / "deploy" / "monitoring" / "grafana.yaml").read_text(
                encoding="utf-8"
            )
        )
    )
    cm = next(
        d
        for d in docs
        if d
        and d.get("kind") == "ConfigMap"
        and "datasources.yaml" in d.get("data", {})
    )
    return {
        ds["uid"]
        for ds in yaml.safe_load(cm["data"]["datasources.yaml"])["datasources"]
    }


def test_uids_unique_and_links_resolve():
    uids = [load(p)["uid"] for p in FILES]
    assert len(uids) == len(set(uids))
    for p in FILES:
        for link in load(p).get("links", []):
            if link.get("type") == "link" and link["url"].startswith("/d/"):
                assert link["url"][3:] in uids, (p.name, link["url"])


def test_home_dashboard_exists():
    home = re.search(
        r"DEFAULT_HOME_DASHBOARD_PATH\s*\n\s*value:\s*(\S+)",
        (ROOT / "deploy" / "monitoring" / "grafana.yaml").read_text(encoding="utf-8"),
    )
    assert home and (DASH / Path(home.group(1)).name).exists()


@pytest.mark.parametrize("path", FILES, ids=lambda p: p.stem)
def test_panels(path: Path):
    d = load(path)
    known = datasource_uids()
    ids, cells = set(), set()
    for p in d["panels"]:
        assert p["id"] not in ids
        ids.add(p["id"])
        g = p["gridPos"]
        assert g["x"] >= 0 and g["w"] > 0 and g["x"] + g["w"] <= 24, (p.get("title"), g)
        for x in range(g["x"], g["x"] + g["w"]):  # ô lưới không chồng nhau
            for y in range(g["y"], g["y"] + g["h"]):
                assert (x, y) not in cells, (path.name, p.get("title"))
                cells.add((x, y))
        for t in p.get("targets", []):
            assert t["datasource"]["uid"] in known
            sql = t.get("rawSQL")
            if sql:  # chỉ đọc catalog có thật của Trino, không lệnh ghi
                assert re.findall(r"\b(iceberg|mongodb)\.\w+\.", sql), p.get("title")
                assert (
                    re.match(r"\s*(select|with)\b", sql, re.I) and ";" not in sql
                ), p.get("title")
                assert sql.count("(") == sql.count(")")
                # tên cột có dấu cách/ngoặc kép làm plugin Trino trả "No data" (16/12) – đặt tên hiển thị bằng displayName
                assert 'AS "' not in sql, p.get("title")
                # alias trùng từ khóa Trino ("AS table" – lỗi "mismatched input 'table'" 16/12)
                assert not re.search(
                    r"\bAS (table|order|group|select|from|where|values)\b", sql, re.I
                ), p.get("title")
                # cột thời gian Iceberg đã là timestamp with time zone trong Trino – with_timezone báo lỗi (16/12)
                assert not re.search(
                    r"with_timezone\((ingest_ts|crawl_ts|committed_at)", sql
                ), p.get("title")


def test_live_dashboard_covers_pipeline():
    live = load(DASH / "joblens-live.json")
    sql = " ".join(
        t.get("rawSQL", "") + t.get("expr", "")
        for p in live["panels"]
        for t in p.get("targets", [])
    )
    for needle in [
        "iceberg.bronze.jobs_raw",
        "mongodb.joblens.province_windows",
        "mongodb.joblens.job_alerts",
        "kafka_topic_partition_current_offset",
        "metrics_joblens_driver_spark_streaming_",
    ]:
        assert needle in sql
