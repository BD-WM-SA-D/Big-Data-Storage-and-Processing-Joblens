"""Cấu hình giám sát (deploy/monitoring): quy tắc cảnh báo Prometheus đọc được và đủ các cảnh báo từ lỗi thật.

Cú pháp PromQL được promtool trong pod Prometheus kiểm lúc cài (deploy/monitoring/install.sh); ở đây kiểm cấu trúc
để lỗi YAML không đợi tới lúc helm install mới lộ.
"""

from __future__ import annotations

import re
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]
MON = ROOT / "deploy" / "monitoring"


def rules() -> list[dict]:
    values = yaml.safe_load(
        (MON / "prometheus-values.yaml").read_text(encoding="utf-8")
    )
    groups = values["serverFiles"]["alerting_rules.yml"]["groups"]
    return [r for g in groups for r in g["rules"]]


def test_alert_rules_complete():
    rs = rules()
    names = {r["alert"] for r in rs}
    # mỗi cảnh báo ứng với một lỗi đã gặp khi nạp Tinix (docs/van-hanh-tinix.md mục 2)
    assert {
        "PodOOMKilled",
        "PodRestartingOften",
        "ContainerMemoryNearLimit",
        "ServiceDown",
        "NodeMemoryLow",
    } <= names
    for r in rs:
        assert r["expr"].strip() and r["labels"]["severity"] in {
            "info",
            "warning",
            "critical",
        }
        assert r["annotations"]["summary"] and r["annotations"]["description"]
        # template Go của Prometheus phải cân dấu ngoặc (chart không tpl các file quy tắc)
        for text in r["annotations"].values():
            assert text.count("{{") == text.count("}}")


def test_light_footprint_and_pinned_chart():
    values = yaml.safe_load(
        (MON / "prometheus-values.yaml").read_text(encoding="utf-8")
    )
    assert values["alertmanager"]["enabled"] is False
    assert values["prometheus-pushgateway"]["enabled"] is False
    assert values["server"]["resources"]["limits"]["memory"] == "1Gi"
    install = (MON / "install.sh").read_text(encoding="utf-8")
    assert re.search(r"PROMETHEUS_CHART_VERSION=\d+\.\d+\.\d+", install)
    assert "promtool check rules" in install
    grafana = (MON / "grafana.yaml").read_text(encoding="utf-8")
    assert "prometheus-server.monitoring.svc.cluster.local" in grafana
