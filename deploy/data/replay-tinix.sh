#!/usr/bin/env bash
# Replay tin Tinix vào topic jobs.raw.tinix.v1 – đường luồng của dữ liệu chính (docs/adr/0002-tinix-du-lieu-chinh.md).
# Mặc định gửi tin năm 2026 (năm chưa trọn: đóng vai "tin mới đăng"), crawl_ts = lúc gửi. Tin 2022–2025 vào bronze
# bằng đường lô: bash deploy/spark/submit.sh ingest_tinix --sink bronze. Một pod Python nhỏ (producer confluent-kafka).
#   bash deploy/data/replay-tinix.sh                    # 3.000 tin 2026, 50 tin/giây (~1 phút)
#   bash deploy/data/replay-tinix.sh 0 200              # mọi tin 2026 (~42 nghìn), 200 tin/giây (~4 phút)
#   bash deploy/data/replay-tinix.sh 3000 50 --years 2025
# Cần: deploy/data/upload-tinix.sh đã chạy; job streaming bronze_jobs đang chạy nếu muốn thấy dữ liệu vào bronze.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=deploy/lib.sh
. "${HERE}/../lib.sh"

LIMIT="${1:-3000}"
RATE="${2:-50}"
shift $(( $# < 2 ? $# : 2 ))
EXTRA=""
for a in "$@"; do EXTRA+=", $(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]))' "$a")"; done
NS=compute
JOB="tinix-replay-$(date +%H%M%S)"

load_env
kubectl apply -f "${REPO_ROOT}/deploy/spark/rbac.yaml" >/dev/null
s3_secret "$NS"
TAG="$(spark_image)"

kubectl apply -f - >/dev/null <<EOF
apiVersion: batch/v1
kind: Job
metadata:
  name: ${JOB}
  namespace: ${NS}
  labels:
    app.kubernetes.io/part-of: joblens
spec:
  backoffLimit: 0
  ttlSecondsAfterFinished: 600
  template:
    metadata:
      labels:
        app: tinix-replay
    spec:
      restartPolicy: Never
      containers:
        - name: replay
          image: ${TAG}
          imagePullPolicy: IfNotPresent
          command: ["python3", "/opt/joblens/ingest_tinix.py", "--sink", "kafka",
                    "--limit", "${LIMIT}", "--rate", "${RATE}", "--batch", "100"${EXTRA}]
          env:
            - name: JOBLENS_KAFKA_BOOTSTRAP
              value: joblens-kafka-bootstrap.ingest.svc.cluster.local:9092
            - name: JOBLENS_S3_ENDPOINT
              value: http://seaweedfs-all-in-one.lakehouse.svc.cluster.local:8333
          envFrom:
            - secretRef:
                name: joblens-s3
          resources:
            requests:
              cpu: 100m
              memory: 512Mi
            limits:
              memory: 1536Mi  # đọc cột văn bản của cả năm 2026 (~42 nghìn tin) vào RAM trước khi gửi
          volumeMounts:
            - name: tmp
              mountPath: /tmp
      volumes:
        - name: tmp
          emptyDir: {}
EOF

echo "==> Replay Tinix ${LIMIT} tin (0 = tất cả), ${RATE} tin/giây – job ${NS}/${JOB}"
kubectl wait pod -n "$NS" -l "job-name=${JOB}" --for=condition=Ready --timeout=180s >/dev/null 2>&1 || true
kubectl logs -n "$NS" -f "job/${JOB}"
if kubectl wait -n "$NS" "job/${JOB}" --for=condition=Complete --timeout=60s >/dev/null; then
  echo "==> Xong"
else
  echo "Job lỗi – xem: kubectl describe job -n $NS $JOB"; exit 1
fi
