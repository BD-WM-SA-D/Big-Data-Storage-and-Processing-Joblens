#!/usr/bin/env bash
# Ghép Web Mining vào nền tảng (issue #2, ADR 0001 D3):
#   1. clone repo WM vào ~/.cache/joblens/, với mỗi image checkout đúng commit của nó (deploy/mining/images.env),
#      build bản stub (không model, không torch – nhỏ, vài giây) bằng Dockerfile của WM, nạp vào cụm k3d;
#      triển khai mining-service (Deployment + Service trong namespace serving – mining-service.yaml, ADR 0002);
#   2. tạo bronze.reviews_raw và các bảng silver của WM (Spark job bronze_reviews – image WM không tự tạo bảng);
#   3. ghi chế độ cho DAG vào ConfigMap joblens-mining (orchestration) rồi cài lại Airflow để DAG nhận Variable.
# Chạy từ gốc repo:  bash deploy/mining/install.sh [stub|full|off]   (mặc định stub)
#   full: bản thật do WM build trên máy WM vì cần thư mục data/ không có trong git – skill-extractor target `ml`
#         (PhoBERT, ~3 GB), absa-scorer target `light`, benefit-extractor target `rules` (không torch),
#         mining-service kèm chỉ mục gợi ý. Tag không có hậu tố -stub. WM gửi file image
#         (docker save) qua kênh nội bộ; trên máy này: docker load -i <file> rồi chạy lại script với full (script
#         tự k3d image import). Thiếu một image thật mà vẫn muốn chạy phần còn lại: STUB_MISSING=1 → image thiếu
#         dùng bản stub (tag -stub ghi trong ConfigMap và cột *_version của bảng, không lẫn với bản thật).
#   off:  tắt các task mô hình trong DAG (gold vẫn chạy, các bảng WM để rỗng), gỡ mining-service
# job-dedup: WM bỏ từ 28/11 (issue #5) – không build, DAG không gọi.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=../lib.sh
. "${HERE}/../lib.sh"
# shellcheck source=images.env
. "${HERE}/images.env"
MODE="${1:-stub}"
case "$MODE" in stub|full|off) ;; *) echo "Dùng: $0 [stub|full|off]"; exit 1 ;; esac

SRC="${XDG_CACHE_HOME:-$HOME/.cache}/joblens/web-mining-${WM_REF}"
if [ "$MODE" != off ] && [ ! -d "$SRC/.git" ]; then
  git clone -q "$WM_REPO" "$SRC"
fi
[ "$MODE" = off ] || git -C "$SRC" fetch -q origin

IMAGES=(skill_extractor benefit_extractor absa_scorer mining_service)
declare -A VERSION=([skill_extractor]="$SKILL_EXTRACTOR_VERSION" [benefit_extractor]="$BENEFIT_EXTRACTOR_VERSION"
                    [absa_scorer]="$ABSA_SCORER_VERSION" [mining_service]="$MINING_SERVICE_VERSION")
declare -A REF=([skill_extractor]="$SKILL_EXTRACTOR_REF" [benefit_extractor]="$BENEFIT_EXTRACTOR_REF"
                [absa_scorer]="$ABSA_SCORER_REF" [mining_service]="$MINING_SERVICE_REF")
declare -A TAG

build_stub() {  # build_stub JOB TAG SHA – bản stub từ Dockerfile của WM ở commit đang checkout
  echo "==> Build $2 (Dockerfile của WM @ $3, bản stub)"
  if [ "$1" = mining_service ]; then  # không kèm chỉ mục (data/index không có trong git) → /health "degraded"
    docker build -q -f "$SRC/images/mining-service/Dockerfile" -t "$2" "$SRC" >/dev/null
  else
    docker build -q -f "$SRC/images/batch/Dockerfile" --target stub --build-arg "JOB=$1" \
      --build-arg "VERSION=${VERSION[$1]}-$3" -t "$2" "$SRC" >/dev/null
  fi
  k3d image import "$2" -c joblens >/dev/null && echo "    đã nạp vào cụm"
}

for job in "${IMAGES[@]}"; do
  name="joblens/${job//_/-}"
  [ "$MODE" = off ] && { TAG[$job]="${name}:${VERSION[$job]}-none"; continue; }
  git -C "$SRC" checkout -q "${REF[$job]}"
  sha="$(git -C "$SRC" rev-parse --short=7 HEAD)"
  if [ "$MODE" = stub ]; then
    TAG[$job]="${name}:${VERSION[$job]}-${sha}-stub"
    build_stub "$job" "${TAG[$job]}" "$sha"
  elif docker image inspect "${name}:${VERSION[$job]}-${sha}" >/dev/null 2>&1; then
    TAG[$job]="${name}:${VERSION[$job]}-${sha}"
    k3d image import "${TAG[$job]}" -c joblens >/dev/null && echo "==> Đã nạp ${TAG[$job]} (bản thật)"
  elif [ "${STUB_MISSING:-0}" = 1 ]; then
    echo "    chưa có ${name}:${VERSION[$job]}-${sha} – dùng bản stub (STUB_MISSING=1)"
    TAG[$job]="${name}:${VERSION[$job]}-${sha}-stub"
    build_stub "$job" "${TAG[$job]}" "$sha"
  else
    echo "Chưa có ${name}:${VERSION[$job]}-${sha} trên máy – nhận file image từ WM, docker load -i <file>, rồi" \
         "chạy lại; hoặc STUB_MISSING=1 để tạm dùng bản stub cho image thiếu." >&2
    exit 1
  fi
done

echo "==> Bảng bronze.reviews_raw + bảng silver của WM (Spark job bronze_reviews)"
EXECUTORS=0 DRIVER_MEMORY="${DRIVER_MEMORY:-1g}" bash "${REPO_ROOT}/deploy/spark/submit.sh" bronze_reviews

echo "==> mining-service (namespace serving)"
if [ "$MODE" = off ]; then
  kubectl delete -f "${HERE}/mining-service.yaml" --ignore-not-found >/dev/null
  echo "    đã gỡ"
else
  sed "s|joblens/mining-service:IMAGE_TAG|${TAG[mining_service]}|" "${HERE}/mining-service.yaml" | kubectl apply -f - >/dev/null
  kubectl rollout status deployment/mining-service -n serving --timeout=180s
  # /health qua Service (đúng đường app gọi), chạy python có sẵn trong image – không kéo thêm image curl
  kubectl exec -n serving deploy/mining-service -- python -c "import urllib.request as u; print(u.urlopen(
    'http://mining-service.serving.svc.cluster.local:8091/health', timeout=5).read().decode())" \
    || echo "    /health chưa trả lời"
  echo "    URL nội bộ cho app (JOBLENS_MINING_URL): http://mining-service.serving.svc.cluster.local:8091"
fi

echo "==> ConfigMap joblens-mining (chế độ + tag cho DAG)"
kubectl create configmap joblens-mining -n orchestration \
  --from-literal=mode="$MODE" \
  --from-literal=skill_extractor="${TAG[skill_extractor]}" \
  --from-literal=benefit_extractor="${TAG[benefit_extractor]}" \
  --from-literal=absa_scorer="${TAG[absa_scorer]}" \
  --from-literal=mining_service="${TAG[mining_service]}" \
  --dry-run=client -o yaml | kubectl apply -f - >/dev/null
kubectl get configmap joblens-mining -n orchestration -o jsonpath='{.data}'; echo

echo "==> Cài lại Airflow để DAG nhận Variable mới (joblens_mining_*)"
bash "${REPO_ROOT}/deploy/airflow/install.sh"
echo "Xong. DAG joblens_pipeline: bronze_reviews → … → mining_skills → mining_benefits → mining_absa → dbt_build_gold (chế độ $MODE)."
