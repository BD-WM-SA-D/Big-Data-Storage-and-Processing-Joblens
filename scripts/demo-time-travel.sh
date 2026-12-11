#!/usr/bin/env bash
# Phục hồi bằng Iceberg: một lần chạy lỗi làm hỏng bảng gold → đọc lại dữ liệu cũ bằng time travel → quay bảng về
# snapshot trước lỗi (rollback), không cần bản sao lưu. Dùng cho demo và mục "chịu lỗi" của báo cáo.
#   bash scripts/demo-time-travel.sh                                  # bảng mặc định gold.mart_salary_role_region
#   bash scripts/demo-time-travel.sh gold.mart_skill_demand_yearly
# "Lỗi" là một lệnh DELETE có chủ ý trên bảng gold của repo này (dbt dựng lại được bất cứ lúc nào bằng
# bash scripts/dbt.sh build). Không đụng bronze/silver, không đụng bảng của repo khác.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
T="${1:-gold.mart_salary_role_region}"
SCHEMA="${T%%.*}"; NAME="${T#*.}"
[ "$SCHEMA" = gold ] || { echo "Chỉ dùng cho bảng gold (dbt dựng lại được)"; exit 1; }
FQ="iceberg.${SCHEMA}.${NAME}"
# bảng metadata của Iceberg trong Trino: tên có "$" phải đặt trong nháy kép (lỗi cú pháp ở lần chạy 11/12/2026)
SNAPS="iceberg.${SCHEMA}.\"${NAME}\$snapshots\""
v() { TRINO_FORMAT=CSV_UNQUOTED bash scripts/trino.sh "$1" | tail -1; }
q() { echo "    SQL> $1"; bash scripts/trino.sh "$1"; echo; }

echo "==> 1. Trạng thái hiện tại"
SNAP=$(v "SELECT snapshot_id FROM ${SNAPS} ORDER BY committed_at DESC LIMIT 1")
N0=$(v "SELECT count(*) FROM ${FQ}")
echo "    snapshot hiện tại: $SNAP; $N0 dòng"
q "SELECT committed_at, snapshot_id, operation, element_at(summary, 'added-records') AS added, element_at(summary, 'deleted-records') AS deleted FROM ${SNAPS} ORDER BY committed_at DESC LIMIT 5"

echo "==> 2. Mô phỏng một lần chạy lỗi: xóa nhầm một nửa bảng"
bash scripts/trino.sh "DELETE FROM ${FQ} WHERE rand() < 0.5" >/dev/null
N1=$(v "SELECT count(*) FROM ${FQ}")
echo "    sau lỗi: $N1 dòng (mất $(( N0 - N1 )))"

echo "==> 3. Time travel: đọc bảng như ở snapshot trước lỗi, không sửa gì"
NT=$(v "SELECT count(*) FROM ${FQ} FOR VERSION AS OF ${SNAP}")
echo "    FOR VERSION AS OF ${SNAP}: $NT dòng"

echo "==> 4. Rollback: đưa bảng về snapshot trước lỗi (chỉ đổi con trỏ metadata, không chép dữ liệu)"
t0=$(date +%s%N)
bash scripts/trino.sh "ALTER TABLE ${FQ} EXECUTE rollback_to_snapshot(${SNAP})" >/dev/null 2>&1 \
  || bash scripts/trino.sh "CALL iceberg.system.rollback_to_snapshot('${SCHEMA}', '${NAME}', ${SNAP})" >/dev/null
MS=$(( ($(date +%s%N) - t0) / 1000000 ))
N2=$(v "SELECT count(*) FROM ${FQ}")
echo "    sau rollback: $N2 dòng, $MS ms"

echo
echo "| Bước | Số dòng |"
echo "|---|---|"
echo "| Trước lỗi (snapshot $SNAP) | $N0 |"
echo "| Sau DELETE nhầm | $N1 |"
echo "| Time travel về snapshot cũ | $NT |"
echo "| Sau rollback (${MS} ms) | $N2 |"
[ "$N2" -eq "$N0" ] && echo "ĐẠT: bảng về đúng trạng thái trước lỗi." || { echo "KHÔNG ĐẠT"; exit 1; }
echo "Snapshot lỗi vẫn nằm trong lịch sử tới khi expire_snapshots (iceberg_maintenance) dọn."
