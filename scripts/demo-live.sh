#!/usr/bin/env bash
# Bật / tắt luồng dữ liệu cho buổi demo – đi cùng dashboard Grafana "JobLens – Live" (/d/joblens-live).
#
#   bash scripts/demo-live.sh prepare      # trước buổi demo: tạm dừng Airflow, build image, gửi đăng ký cảnh báo mẫu
#   bash scripts/demo-live.sh start [RATE] # khi giảng viên yêu cầu: bật 3 truy vấn streaming rồi replay tin (mặc định 50 tin/s)
#   bash scripts/demo-live.sh rate RATE    # đổi tốc độ gửi ngay lúc demo (ví dụ 200) – dashboard thấy sau ~20 giây
#   bash scripts/demo-live.sh kill         # thử chịu lỗi: giết bronze_jobs giữa lúc tin đang đến (② còn 2/3)
#   bash scripts/demo-live.sh resume       # chạy lại bronze_jobs từ checkpoint: bắt kịp, ô "trùng" vẫn 0
#   bash scripts/demo-live.sh stop         # dừng replay và cả 3 truy vấn
#   bash scripts/demo-live.sh status       # pod đang chạy, RAM
#
# 3 truy vấn Spark Structured Streaming (Spark local mode, mỗi job một pod – vừa máy 11 GB):
#   bronze_jobs          Kafka → Iceberg bronze (exactly-once, checkpoint giữ nguyên qua các buổi)
#   stream_province_windows  Kafka → cửa sổ 5 phút × tỉnh, watermark → MongoDB province_windows
#   stream_job_alerts    Kafka × đăng ký cảnh báo → alerts.job_match.v1 + MongoDB job_alerts
# Hai truy vấn sau dùng checkpoint mới mỗi lần start (bắt đầu từ "bây giờ", không xử lý dồn dữ liệu cũ).
# Replay: tin Tinix năm 2026 qua deploy/data/replay-tinix.sh (crawl_ts = lúc gửi), chạy nền tới khi stop.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=deploy/lib.sh
. "${ROOT}/deploy/lib.sh"
NS=compute
LOG="${HOME}/.cache/joblens"
mkdir -p "$LOG"
JOBS=(bronze_jobs stream_province_windows stream_job_alerts)

prefix() { echo "$1" | tr '_' '-'; }
running() {  # running JOB – tên pod đang Running của job (rỗng nếu không có)
  kubectl get pod -n "$NS" -l "joblens-spark-app-prefix=$(prefix "$1")" --field-selector=status.phase=Running \
    -o name 2>/dev/null | head -1
}
replay_jobs() { kubectl get jobs -n "$NS" -o name 2>/dev/null | grep '/tinix-replay-' || true; }

stop_replay() {
  local j
  for j in $(replay_jobs); do kubectl delete -n "$NS" "$j" --wait=false >/dev/null; done
}

start_job() {  # start_job JOB [tham số…] – chạy nền một job streaming (local mode), log ở ~/.cache/joblens
  local j="$1"; shift
  EXECUTORS=0 DRIVER_MEMORY=1g nohup bash deploy/spark/submit.sh "$j" "$@" >"${LOG}/demo-live-${j}.log" 2>&1 &
}
wait_running() {  # wait_running JOB – chờ pod Running (tối đa 5 phút)
  printf "    chờ %-24s" "$1"
  for _ in $(seq 1 150); do [ -n "$(running "$1")" ] && break; sleep 2; done
  if [ -n "$(running "$1")" ]; then echo "Running"; else echo "KHÔNG LÊN – xem ${LOG}/demo-live-${1}.log"; exit 1; fi
}

start_replay() {  # start_replay RATE – gửi mọi tin 2026 (~42 nghìn) ở RATE tin/giây, chạy nền
  nohup bash deploy/data/replay-tinix.sh 0 "$1" >"${LOG}/demo-live-replay.log" 2>&1 &
  echo "    replay ${1} tin/giây (log: ${LOG}/demo-live-replay.log)"
}

case "${1:-}" in
prepare)
  echo "==> 1/3 Tạm dừng Airflow (streaming và DAG không chạy cùng lúc trên máy 11 GB)"
  bash scripts/demo-mode.sh streaming
  echo "==> 2/3 Build và nạp image Spark (bỏ qua nếu đã có)"
  load_env
  spark_image >/dev/null
  echo "==> 3/3 Gửi đăng ký cảnh báo mẫu"
  bash scripts/demo-job-alerts.sh subs
  echo "Sẵn sàng. Mở Grafana: bash scripts/demo-ui.sh → http://localhost:3000/d/joblens-live"
  ;;
start)
  RATE="${2:-50}"
  for j in "${JOBS[@]}"; do
    [ -z "$(running "$j")" ] || { echo "$j đang chạy ($(running "$j")) – chạy 'bash scripts/demo-live.sh stop' trước."; exit 1; }
  done
  STAMP="$(date +%Y%m%d%H%M%S)"
  # Nạp image một lần trước: 16/12 ba submit.sh song song cùng nạp image mới vào k3d và đụng nhau ở container
  # k3d-joblens-tools ("Conflict … already in use") – job thứ hai không lên. Sau bước này submit.sh thấy image có
  # sẵn trên mọi node và bỏ qua bước nạp.
  echo "==> Kiểm tra image Spark (build/nạp nếu mã đã đổi, ~2 phút)"
  docker rm -f k3d-joblens-tools >/dev/null 2>&1 || true
  load_env
  spark_image >/dev/null
  echo "==> Bật 3 truy vấn streaming (local mode, mỗi job một pod, lần lượt)"
  start_job bronze_jobs --trigger "10 seconds"
  wait_running bronze_jobs
  start_job stream_province_windows --checkpoint "province_windows_demo_${STAMP}"
  wait_running stream_province_windows
  start_job stream_job_alerts --checkpoint "job_alerts_demo_${STAMP}"
  wait_running stream_job_alerts
  echo "==> Chờ 30 giây cho Spark khởi tạo truy vấn rồi mới gửi tin"
  sleep 30
  start_replay "$RATE"
  echo "Dashboard: http://localhost:3000/d/joblens-live (số liệu đổi sau ~20 giây). Dừng: bash scripts/demo-live.sh stop"
  ;;
rate)
  RATE="${2:?Thiếu tốc độ, ví dụ: bash scripts/demo-live.sh rate 200}"
  stop_replay
  sleep 2
  start_replay "$RATE"
  ;;
kill)
  echo "==> Giết bronze_jobs giữa lúc chạy (xóa pod – như máy chạy driver mất điện)"
  kubectl delete job -n "$NS" -l "joblens-spark-app-prefix=bronze-jobs" --wait=false >/dev/null
  echo "Trên dashboard: ② còn 2/3, ③ ngừng tăng; tin vẫn vào Kafka. Chạy lại: bash scripts/demo-live.sh resume"
  ;;
resume)
  [ -z "$(running bronze_jobs)" ] || { echo "bronze_jobs đang chạy"; exit 1; }
  start_job bronze_jobs --trigger "10 seconds"
  wait_running bronze_jobs
  echo "bronze_jobs đọc tiếp từ offset trong checkpoint – xem ③ tăng vọt rồi về nhịp, ô \"trùng\" vẫn 0"
  ;;
stop)
  echo "==> Dừng replay và 3 truy vấn streaming"
  stop_replay
  for j in "${JOBS[@]}"; do
    kubectl delete job -n "$NS" -l "joblens-spark-app-prefix=$(prefix "$j")" --wait=false >/dev/null 2>&1 || true
  done
  echo "Đã gửi lệnh dừng. Bật lại Airflow khi xong demo: bash scripts/demo-mode.sh airflow"
  ;;
status)
  for j in "${JOBS[@]}"; do printf "%-24s %s\n" "$j" "$(running "$j" || true)"; done
  printf "%-24s %s\n" "replay" "$(replay_jobs | tr '\n' ' ')"
  bash scripts/demo-mode.sh status
  ;;
*)
  sed -n '2,17p' "$0"; exit 1 ;;
esac
