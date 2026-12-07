#!/usr/bin/env bash
# Tải bộ Tinix Vietnamese Job Descriptions (Hugging Face tinixai/vietnamese-job-descriptions; Le et al., CareerPathKG,
# EACL 2026 Industry Track; giấy phép CC BY-NC 4.0 – chỉ học tập/nghiên cứu, trích dẫn khi dùng) rồi đưa các file
# parquet lên s3://joblens/raw/tinix/ trong cụm. File tải về nằm ở data/tinix/ (đã gitignore) – KHÔNG commit dữ liệu.
# Đã có file (ví dụ nhóm WM gửi data.parquet): đặt vào data/tinix/ trước, script bỏ qua bước tải.
# Chạy từ gốc repo, sau deploy/storage/install.sh:  bash deploy/data/upload-tinix.sh
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
# shellcheck source=deploy/lib.sh
. "${HERE}/../lib.sh"
load_env

DEST_DIR="${REPO_ROOT}/data/tinix"
PREFIX=raw/tinix
mkdir -p "$DEST_DIR"

if ! find "$DEST_DIR" -name '*.parquet' -type f | grep -q .; then
  echo "==> Tải Tinix từ Hugging Face (chỉ file parquet)"
  uv run --quiet --with "huggingface_hub>=0.25" python - "$DEST_DIR" <<'PY'
import sys
from huggingface_hub import snapshot_download
snapshot_download(repo_id="tinixai/vietnamese-job-descriptions", repo_type="dataset", local_dir=sys.argv[1],
                  allow_patterns=["*.parquet"])
PY
fi
mapfile -t FILES < <(find "$DEST_DIR" -name '*.parquet' -type f -not -name 'clean*' | sort)
[ "${#FILES[@]}" -gt 0 ] || { echo "Không thấy file parquet trong $DEST_DIR"; exit 1; }
for f in "${FILES[@]}"; do echo "    $f ($(du -h "$f" | cut -f1)), sha256 $(sha256sum "$f" | cut -c1-16)…"; done

echo "==> Đưa lên s3://${JOBLENS_S3_BUCKET:-joblens}/${PREFIX}/"
kubectl port-forward -n lakehouse svc/seaweedfs-all-in-one 18333:8333 >/dev/null 2>&1 &
PF=$!; trap 'kill $PF 2>/dev/null || true' EXIT
sleep 3
uv run --quiet --with "boto3>=1.35" python - "${JOBLENS_S3_BUCKET:-joblens}" "$PREFIX" "${FILES[@]}" <<'PY'
import os, sys
import boto3
from botocore.config import Config
bucket, prefix, *paths = sys.argv[1:]
# SeaweedFS: bắt buộc path-style (http://host/bucket/key) – kiểu mặc định đưa bucket vào tên miền
s3 = boto3.client("s3", endpoint_url="http://localhost:18333", region_name=os.environ["JOBLENS_S3_REGION"],
                  config=Config(s3={"addressing_style": "path"}),
                  aws_access_key_id=os.environ["JOBLENS_S3_ACCESS_KEY_ID"],
                  aws_secret_access_key=os.environ["JOBLENS_S3_SECRET_ACCESS_KEY"])
for i, path in enumerate(paths):
    key = f"{prefix}/part-{i:03d}.parquet"
    s3.upload_file(path, bucket, key)
    print(f"    {os.path.basename(path)} → s3://{bucket}/{key} ({s3.head_object(Bucket=bucket, Key=key)['ContentLength']:,} byte)")
PY
echo "Xong. Đường lô (2022–2025 → bronze):  DRIVER_MEMORY=2g bash deploy/spark/submit.sh ingest_tinix --sink bronze"
echo "      Đường luồng (2026 → Kafka):         bash deploy/data/replay-tinix.sh"
