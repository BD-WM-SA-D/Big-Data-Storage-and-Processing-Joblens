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


def test_streaming_metrics_wired_end_to_end():
    """Cảnh báo streaming chỉ có nghĩa khi cả ba đầu cùng khớp: Kafka Exporter bật, driver Spark mở số đo và được
    Prometheus scrape, tên query cố định (tên số đo chứa tên query)."""
    names = {r["alert"] for r in rules()}
    assert {"KafkaDataNotConsumed", "StreamFallingBehind", "StreamBatchSlow"} <= names
    exprs = " ".join(r["expr"] for r in rules())
    assert "kafka_topic_partition_current_offset" in exprs
    assert "metrics_joblens_driver_spark_streaming_bronze_jobs_" in exprs

    kafka = list(
        yaml.safe_load_all(
            (ROOT / "deploy/kafka/kafka-cluster.yaml").read_text(encoding="utf-8")
        )
    )
    exporter = next(d for d in kafka if d["kind"] == "Kafka")["spec"]["kafkaExporter"]
    ann = exporter["template"]["pod"]["metadata"]["annotations"]
    assert ann["prometheus.io/scrape"] == "true" and ann["prometheus.io/port"] == "9404"

    session = (ROOT / "spark-jobs/bronze_jobs.py").read_text(encoding="utf-8")
    assert '"spark.metrics.namespace", "joblens"' in session
    assert (
        "PrometheusServlet" in session
        and "spark.sql.streaming.metricsEnabled" in session
    )
    assert 'queryName("bronze_jobs")' in session
    assert 'queryName("province_windows")' in (
        ROOT / "spark-jobs/stream_province_windows.py"
    ).read_text(encoding="utf-8")

    submit = (ROOT / "deploy/spark/submit.sh").read_text(encoding="utf-8")
    assert (
        "spark.kubernetes.driver.annotation.prometheus.io/scrape=true" in submit
    )  # cluster mode
    assert 'prometheus.io/scrape: "true"' in submit  # local mode (Job)
    assert submit.count("/metrics/prometheus") == 2


def test_streaming_dashboard_uses_prometheus():
    import json

    d = json.loads(
        (MON / "dashboards" / "joblens-streaming.json").read_text(encoding="utf-8")
    )
    assert d["uid"] == "joblens-streaming"
    queries = [t["expr"] for p in d["panels"] for t in p.get("targets", [])]
    assert any("kafka_topic_partition_current_offset" in q for q in queries)
    assert any("inputRate_total" in q for q in queries) and any(
        "_latency_" in q for q in queries
    )
    for p in d["panels"]:
        if p["type"] != "text":
            assert p["datasource"]["uid"] == "prometheus"
