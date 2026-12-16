#!/usr/bin/env bash
# Thử chịu lỗi: giết driver của job streaming bronze_jobs GIỮA LÚC đang replay tin vào Kafka, chạy lại job từ
# checkpoint, rồi đối soát Kafka ↔ bronze. Đạt khi mọi message của lượt replay có đúng một dòng trong bronze:
# không mất (đủ số offset) và không trùng (không có cặp partition/offset nào hai dòng).
# Cơ chế được kiểm: checkpoint Kafka offset trên PVC spark-checkpoints + ghi Iceberg một lần theo khóa micro-batch
# (bronze_jobs.append_once). Kết quả ghi ~/.cache/joblens/exactly-once-<thời điểm>.md – chép số vào báo cáo.
#
# Ba kịch bản (tham số thứ tư):
#   kill  (mặc định) giết pod driver sau KILL_AFTER giây – sập ở thời điểm bất kỳ, như máy/pod chết thật.
#   crash job tự thoát ngay SAU khi commit Iceberg, TRƯỚC khi checkpoint ghi batch xong (--crash-after-rows) – tình
#         huống xấu nhất của foreachBatch: lần chạy lại phải nhận ra batch đã ghi và bỏ qua (đếm ở dòng "bỏ qua").
#   node  sau KILL_AFTER giây DỪNG CẢ MỘT NODE k3d (docker stop – như máy mất điện) trong NODE_DOWN giây (mặc định
#         60), bật lại, chờ node Ready. Node bị dừng: node chạy driver nếu là agent; nếu driver ở server thì node chạy
#         Kafka broker (mất nguồn dữ liệu giữa chừng). Không bao giờ dừng server (mất API server). Driver luôn nằm cùng
#         node với PVC local-path spark-checkpoints (16/12: PVC ở server-0 → driver luôn ở server-0, chạy lại không
#         đổi được). Đây là "máy khởi động lại", không phải "mất máy": PVC local-path không chuyển được sang node khác.
#         Driver còn sống sau khi node bật lại thì không chạy lại – đo xem nó tự bắt kịp không.
# Cần: cụm chạy, Tinix đã upload (deploy/data/upload-tinix.sh), KHÔNG có job bronze_jobs nào đang chạy
# (script tự chạy và tự giết). Chế độ streaming: bash scripts/demo-mode.sh streaming.
#   bash scripts/test-exactly-once.sh                    # 3.000 tin, 50 tin/giây, giết driver sau 20 giây
#   bash scripts/test-exactly-once.sh 3000 50 20 crash   # tự sập sau khi ghi ~1/3 số tin
#   NODE_DOWN=60 bash scripts/test-exactly-once.sh 3000 50 20 node   # tắt node của driver 60 giây
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
N="${1:-3000}"; RATE="${2:-50}"; KILL_AFTER="${3:-20}"; MODE="${4:-kill}"
case "$MODE" in kill|crash|node) ;; *) echo "Kịch bản phải là kill, crash hoặc node"; exit 1 ;; esac
NODE_DOWN="${NODE_DOWN:-60}"; NODE=""; WHAT=""; DOWN_S=0; NODE_READY_S=0
TOPIC=jobs.raw.tinix.v1
NS=compute
CACHE="${XDG_CACHE_HOME:-$HOME/.cache}/joblens"; mkdir -p "$CACHE"
OUT="$CACHE/exactly-once-$(date +%Y%m%dT%H%M%S).md"
LOG1="$CACHE/eo-stream-1.log"; LOG2="$CACHE/eo-stream-2.log"; LOGR="$CACHE/eo-replay.log"

v() { TRINO_FORMAT=CSV_UNQUOTED bash scripts/trino.sh "$1" 2>/dev/null | tail -1; }
kafka_end() {  # tổng offset cuối của topic = số message từng vào topic
  kubectl exec -n ingest joblens-dual-role-0 -c kafka -- /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --time -1 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
bronze_n() { v "SELECT count(*) FROM iceberg.bronze.jobs_raw WHERE kafka_topic = '$TOPIC'"; }
driver() {  # pod driver đang chạy của bronze_jobs (local mode: pod của Job; cluster mode: <app>-…-driver)
  kubectl get pod -n "$NS" -l spark-role=driver --field-selector=status.phase=Running -o name 2>/dev/null \
    | grep -m1 'pod/bronze-jobs-' || true
}
start_stream() {  # start_stream LOG [tham số thêm] – chạy bronze_jobs nền, chờ driver Running
  local log="$1"; shift
  bash deploy/spark/submit.sh bronze_jobs --trigger "10 seconds" "$@" >"$log" 2>&1 &
  for _ in $(seq 1 90); do [ -n "$(driver)" ] && return 0; sleep 2; done
  echo "Driver bronze_jobs không lên – xem $log" >&2; exit 1
}
wait_caught_up() {  # chờ bronze = Kafka (tối đa $1 giây)
  local target; target=$(kafka_end)
  for _ in $(seq 1 $(( $1 / 5 ))); do [ "$(bronze_n)" -ge "$target" ] && return 0; sleep 5; done
  return 1
}

[ -z "$(driver)" ] || { echo "Đang có bronze_jobs chạy ($(driver)) – dừng nó trước (Ctrl+C không đủ: kubectl delete)."; exit 1; }
kubectl get kafkatopic -n ingest jobs-raw-tinix-v1 >/dev/null

echo "==> 1/6 Chạy bronze_jobs, chờ bắt kịp Kafka (mốc đầu)"
start_stream "$LOG1"
wait_caught_up 300 || { echo "bronze chưa bắt kịp Kafka sau 5 phút"; exit 1; }
K0=$(kafka_end); B0=$(bronze_n)
echo "    Kafka $TOPIC: $K0 message; bronze: $B0 dòng"
if [ "$MODE" = crash ]; then  # chạy lại với cờ tự sập: dừng bản vừa bắt kịp (đã checkpoint), bật bản có cờ
  kubectl delete -n "$NS" "$(driver)" >/dev/null 2>&1 || true; sleep 5
  start_stream "$LOG1" --crash-after-rows "$(( N / 3 ))"
fi

echo "==> 2/6 Replay $N tin, $RATE tin/giây (nền)"
bash deploy/data/replay-tinix.sh "$N" "$RATE" >"$LOGR" 2>&1 &
REPLAY=$!

# replay-tinix.sh có thể build lại image (~2 phút) và đọc parquet trước khi gửi tin đầu tiên: chờ tin đầu vào bronze
# rồi mới tính giờ – lần chạy 11/12/2026 giết driver khi replay chưa gửi gì nên kết quả vô nghĩa ("đã ghi 0/3000")
echo "    chờ tin đầu tiên của lượt replay vào bronze…"
for _ in $(seq 1 150); do
  [ "$(bronze_n)" -gt "$B0" ] && break
  kill -0 "$REPLAY" 2>/dev/null || { echo "replay dừng trước khi gửi – xem $LOGR"; exit 1; }
  sleep 4
done
[ "$(bronze_n)" -gt "$B0" ] || { echo "sau 10 phút bronze chưa nhận tin nào – xem $LOGR"; exit 1; }

if [ "$MODE" = kill ]; then
  echo "==> 3/6 Sau ${KILL_AFTER} s: giết driver (mô phỏng sập máy – không cho dừng êm)"
  sleep "$KILL_AFTER"
  B_KILL=$(bronze_n); D=$(driver)
  kubectl delete -n "$NS" "$D" --grace-period=0 --force >/dev/null 2>&1 || true
elif [ "$MODE" = node ]; then
  sleep "$KILL_AFTER"
  D=$(driver); NODE=$(kubectl get -n "$NS" "$D" -o jsonpath='{.spec.nodeName}'); WHAT="node chạy driver"
  if [[ "$NODE" == *server* ]]; then  # driver bị PVC giữ ở server → dừng node của Kafka broker thay vào
    NODE=$(kubectl get pod -n ingest joblens-dual-role-0 -o jsonpath='{.spec.nodeName}'); WHAT="node chạy Kafka broker"
  fi
  if [[ "$NODE" == *server* ]]; then
    echo "Driver và Kafka broker đều ở node điều khiển $NODE – dừng node này làm mất API server. Dừng thử nghiệm."
    kubectl delete -n "$NS" "$D" >/dev/null 2>&1 || true; kill "$REPLAY" 2>/dev/null || true; exit 2
  fi
  echo "==> 3/6 Sau ${KILL_AFTER} s: dừng $WHAT – $NODE (docker stop) trong ${NODE_DOWN} s"
  B_KILL=$(bronze_n)
  t_down=$(date +%s); docker stop "$NODE" >/dev/null
  sleep "$NODE_DOWN"
  docker start "$NODE" >/dev/null; DOWN_S=$(( $(date +%s) - t_down ))
  echo "    bật lại $NODE, chờ Ready…"
  for _ in $(seq 1 90); do
    kubectl get node "$NODE" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null | grep -q True && break
    sleep 2
  done
  NODE_READY_S=$(( $(date +%s) - t_down ))
  # pod driver cũ kẹt ở trạng thái Unknown/Running trên node vừa sập – xóa hẳn để chạy lại từ checkpoint
  [ "$WHAT" = "node chạy driver" ] && kubectl delete -n "$NS" "$D" --grace-period=0 --force >/dev/null 2>&1 || true
else
  echo "==> 3/6 Chờ job tự sập sau khi ghi $(( N / 3 )) dòng"
  for _ in $(seq 1 300); do [ -z "$(driver)" ] && break; sleep 2; done
  B_KILL=$(bronze_n)
fi
echo "    lúc sập: bronze đã ghi $(( B_KILL - B0 ))/$N"
sleep 5

echo "==> 4/6 Chờ replay gửi xong"
# kịch bản node: pod replay có thể nằm trên node vừa tắt → chết giữa chừng; số đã gửi vẫn đo bằng offset Kafka
wait "$REPLAY" || [ "$MODE" = node ] || { echo "replay lỗi – xem $LOGR"; exit 1; }
# Kafka có thể nằm trên node vừa tắt: chờ broker trả offset lại (tối đa 5 phút) trước khi đo
for _ in $(seq 1 60); do [ "$(kafka_end)" -ge "$K0" ] && [ "$(kafka_end)" -gt 0 ] && break; sleep 5; done
K1=$(kafka_end)

echo "==> 5/6 Chạy lại bronze_jobs từ checkpoint, chờ bắt kịp"
t0=$(date +%s); RESTARTED="có"
if [ "$MODE" = node ] && [ -n "$(driver)" ]; then RESTARTED="không – driver tự chạy tiếp"; else start_stream "$LOG2"; fi
caught="có"; wait_caught_up 600 || caught="KHÔNG (quá 10 phút)"
RECOVER=$(( $(date +%s) - t0 ))
B1=$(bronze_n)
DUP=$(v "SELECT count(*) - count(DISTINCT (kafka_partition, kafka_offset)) FROM iceberg.bronze.jobs_raw WHERE kafka_topic = '$TOPIC'")
D=$(driver)
# grep -c in "0" và trả mã 1 khi không khớp – "|| echo 0" in thêm một số 0 nữa (bảng kết quả 11/12 có ô "0 0")
SKIPPED=0
[ -n "$D" ] && SKIPPED=$(kubectl logs -n "$NS" "$D" 2>/dev/null | grep -c "đã có trong" || true)

echo "==> 6/6 Dừng bronze_jobs"
[ -z "$D" ] || kubectl delete -n "$NS" "$D" >/dev/null 2>&1 || true

SENT=$(( K1 - K0 )); WROTE=$(( B1 - B0 ))
OK=$([ "$WROTE" -eq "$SENT" ] && [ "$DUP" -eq 0 ] && echo "ĐẠT" || echo "KHÔNG ĐẠT")
{
  echo "# Thử chịu lỗi bronze_jobs – $(date '+%Y-%m-%d %H:%M:%S') – $OK"
  echo
  echo "| Chỉ số | Giá trị |"
  echo "|---|---|"
  echo "| Message replay vào \`$TOPIC\` (Kafka) | $SENT |"
  echo "| Dòng bronze ghi thêm | $WROTE |"
  echo "| Kịch bản | $MODE$([ "$MODE" = kill ] && echo " (giết driver sau ${KILL_AFTER} s)")$([ "$MODE" = node ] && echo " (dừng node sau ${KILL_AFTER} s)") |"
  [ "$MODE" = node ] && echo "| Node dừng | $WHAT ($NODE) |"
  [ "$MODE" = node ] && echo "| Node tắt / tới khi Ready lại | ${DOWN_S} s / ${NODE_READY_S} s |"
  [ "$MODE" = node ] && echo "| Phải chạy lại job | $RESTARTED |"
  echo "| Đã ghi lúc sập | $(( B_KILL - B0 )) |"
  echo "| Dòng trùng (partition, offset) trong cả topic | $DUP |"
  echo "| Batch được bỏ qua vì đã ghi trước khi sập | $SKIPPED |"
  echo "| Thời gian bắt kịp sau khi chạy lại | ${RECOVER} s (bắt kịp: $caught) |"
} | tee "$OUT"
echo
echo "Đã ghi: $OUT   (log: $LOG1, $LOG2, $LOGR)"
[ "$OK" = "ĐẠT" ]
