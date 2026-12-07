#!/usr/bin/env bash
# Triển khai mining-service của Web Mining (API trực tuyến cho app – ADR 0002) và ghi chế độ vào ConfigMap
# joblens-mining. Từ 06/12/2026 WM không còn image batch (WM PR #9): kỹ năng/đãi ngộ do Spark job enrich_jobs của BD
# tính bằng thư viện WM (xem deploy/mining/images.env) – script này không build image mô hình nào nữa.
# Chạy từ gốc repo:  bash deploy/mining/install.sh [stub|full|off]   (mặc định stub)
#   full: image thật WM gửi (docker save; có chỉ mục gợi ý) – docker load -i <file> trước, script tự k3d image import.
#   stub: build từ Dockerfile của WM ở MINING_SERVICE_REF, không có chỉ mục → /health trả "degraded" (thử đường đi).
#   off:  gỡ mining-service (app tự lùi về từ điển và đếm kỹ năng trùng).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=../lib.sh
. "${HERE}/../lib.sh"
# shellcheck source=images.env
. "${HERE}/images.env"
MODE="${1:-stub}"
case "$MODE" in stub|full|off) ;; *) echo "Dùng: $0 [stub|full|off]"; exit 1 ;; esac

NAME=joblens/mining-service
TAG="${NAME}:${MINING_SERVICE_VERSION}-${MINING_SERVICE_REF}"
case "$MODE" in
  stub)
    SRC="$(wm_checkout "$MINING_SERVICE_REF")"
    TAG="${TAG}-stub"
    echo "==> Build ${TAG} (Dockerfile của WM @ ${MINING_SERVICE_REF}, không chỉ mục)"
    docker build -q -f "$SRC/images/mining-service/Dockerfile" -t "$TAG" "$SRC" >/dev/null
    k3d image import "$TAG" -c joblens >/dev/null && echo "    đã nạp vào cụm" ;;
  full)
    docker image inspect "$TAG" >/dev/null 2>&1 \
      || { echo "Chưa có ${TAG} – nhận file image từ WM, docker load -i <file>, rồi chạy lại." >&2; exit 1; }
    k3d image import "$TAG" -c joblens >/dev/null && echo "==> Đã nạp ${TAG} (bản thật)" ;;
esac

echo "==> mining-service (namespace serving)"
if [ "$MODE" = off ]; then
  kubectl delete -f "${HERE}/mining-service.yaml" --ignore-not-found >/dev/null
  echo "    đã gỡ"
else
  sed "s|joblens/mining-service:IMAGE_TAG|${TAG}|" "${HERE}/mining-service.yaml" | kubectl apply -f - >/dev/null
  kubectl rollout status deployment/mining-service -n serving --timeout=180s
  # /health qua Service (đúng đường app gọi), chạy python có sẵn trong image – không kéo thêm image curl
  kubectl exec -n serving deploy/mining-service -- python -c "import urllib.request as u; print(u.urlopen(
    'http://mining-service.serving.svc.cluster.local:8091/health', timeout=5).read().decode())" \
    || echo "    /health chưa trả lời"
  echo "    URL nội bộ cho app (JOBLENS_MINING_URL): http://mining-service.serving.svc.cluster.local:8091"
fi

kubectl create configmap joblens-mining -n orchestration \
  --from-literal=mode="$MODE" --from-literal=mining_service="$TAG" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
echo "Xong (chế độ $MODE). Kỹ năng/đãi ngộ: task enrich_jobs của DAG – không phụ thuộc chế độ này."
