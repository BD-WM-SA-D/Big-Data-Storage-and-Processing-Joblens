#!/usr/bin/env bash
# Cài giao diện quan sát cho buổi demo vào namespace "monitoring":
#   Grafana 13.2.4 + plugin Trino – dashboards/: joblens-yeu-cau (trang chủ), joblens-live (demo luồng),
#     joblens-streaming (giám sát), joblens-demo (bản checkpoint 10/2026) – đọc Iceberg/MongoDB qua Trino và Prometheus
#   Kafka UI v1.5.0 (chỉ đọc)    – topic, message, lag của consumer
#   Prometheus 3.17.0 (chart 31.2.0) + kube-state-metrics + node-exporter – cảnh báo OOMKilled, pod khởi động lại,
#     RAM máy thấp (prometheus-values.yaml). Profile lite bỏ qua trừ khi JOBLENS_PROMETHEUS=1 (~0,5 GB RAM).
# Cần chạy trước: deploy/kafka, deploy/trino. Chạy từ gốc repo:  bash deploy/monitoring/install.sh
# Sửa dashboard: sửa trên Grafana (đăng nhập admin) → Export JSON → ghi đè file tương ứng trong dashboards/ → chạy lại.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=deploy/lib.sh
. "${HERE}/../lib.sh"
NS=monitoring
rand() { python3 -c "import secrets,string,sys; a=string.ascii_letters+string.digits; print(''.join(secrets.choice(a) for _ in range(int(sys.argv[1]))))" "$1"; }

kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f - >/dev/null
if ! kubectl get secret grafana-admin -n "$NS" >/dev/null 2>&1; then
  kubectl create secret generic grafana-admin -n "$NS" --from-literal=password="$(rand 16)"
fi
kubectl create configmap grafana-dashboards -n "$NS" --from-file="${HERE}/dashboards/" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null

PROMETHEUS_CHART_VERSION=31.2.0   # ứng dụng Prometheus v3.17.0
if [ "$PROFILE" != lite ] || [ "${JOBLENS_PROMETHEUS:-0}" = 1 ]; then
  echo "==> Prometheus (chart ${PROMETHEUS_CHART_VERSION})"
  helm repo add prometheus-community https://prometheus-community.github.io/helm-charts >/dev/null 2>&1 || true
  helm repo update prometheus-community >/dev/null
  helm upgrade --install prometheus prometheus-community/prometheus --version "$PROMETHEUS_CHART_VERSION" \
    -n "$NS" -f "${HERE}/prometheus-values.yaml" --wait --timeout 10m
  # kiểm cú pháp quy tắc cảnh báo bằng promtool có sẵn trong image Prometheus
  kubectl exec -n "$NS" deploy/prometheus-server -c prometheus-server -- \
    promtool check rules /etc/config/alerting_rules.yml
fi

kubectl apply -f "${HERE}/grafana.yaml"
if [ "$PROFILE" = lite ]; then
  # máy 8 GB: bỏ Kafka UI (~300 MB); xem topic bằng Grafana hoặc kubectl. Cài riêng: kubectl apply -f deploy/monitoring/kafka-ui.yaml
  kubectl delete -f "${HERE}/kafka-ui.yaml" --ignore-not-found >/dev/null
else
  kubectl apply -f "${HERE}/kafka-ui.yaml"
fi
# ConfigMap gắn bằng subPath không tự cập nhật → khởi động lại khi chạy lại script
kubectl rollout restart deployment/grafana -n "$NS" >/dev/null
echo "==> Chờ Grafana (lần đầu tải plugin Trino, ~1–2 phút) và Kafka UI"
kubectl rollout status deployment/grafana -n "$NS" --timeout=10m
[ "$PROFILE" = lite ] || kubectl rollout status deployment/kafka-ui -n "$NS" --timeout=10m
kubectl get pods -n "$NS"
echo
echo "Mở bằng: bash scripts/demo-ui.sh  – Grafana http://localhost:3000 (không cần đăng nhập để xem;"
echo "admin / $(kubectl get secret grafana-admin -n "$NS" -o jsonpath='{.data.password}' | base64 -d)), Kafka UI http://localhost:8081,"
echo "Prometheus http://localhost:9090/alerts (cảnh báo đang bật)"
