#!/usr/bin/env bash
# Bật / tắt luồng dữ liệu cho buổi demo – đi cùng dashboard Grafana "JobLens – Live" (/d/joblens-live).
#
#   bash scripts/demo-live.sh prepare      # trước buổi demo: tạm dừng Airflow, build image, gửi đăng ký cảnh báo mẫu
#   bash scripts/demo-live.sh start [RATE] # khi giảng viên yêu cầu: bật ứng dụng streaming rồi replay tin (mặc định 50 tin/s)
#   bash scripts/demo-live.sh rate RATE    # đổi tốc độ gửi ngay lúc demo (tối đa 100) – dashboard thấy sau ~20 giây
#   bash scripts/demo-live.sh kill         # thử chịu lỗi: giết ứng dụng streaming giữa lúc tin đang đến (② về 0/3)
#   bash scripts/demo-live.sh resume       # chạy lại từ checkpoint: cả 3 truy vấn đọc tiếp, ô "Duplicates" vẫn 0
#   bash scripts/demo-live.sh stop         # dừng replay và cả 3 truy vấn
#   bash scripts/demo-live.sh status       # pod đang chạy, RAM
#
# Một ứng dụng Spark (spark-jobs/stream_demo.py, local mode, một pod) chạy 3 truy vấn Structured Streaming:
#   bronze_jobs       Kafka → Iceberg bronze (exactly-once, checkpoint giữ nguyên qua các buổi)
#   province_windows  Kafka → cửa sổ 5 phút × tỉnh, watermark → MongoDB province_windows
#   job_alerts        Kafka × đăng ký cảnh báo → alerts.job_match.v1 + MongoDB job_alerts
# Hai truy vấn sau dùng checkpoint mới mỗi lần start (bắt đầu từ "bây giờ"); resume dùng lại checkpoint đó.
# (16/12: ba pod riêng không vừa máy 11 GB – pod job_alerts chết, lần nạp image bị giết, exit 137.)
# Replay: tin Tinix năm 2026 qua deploy/data/replay-tinix.sh (crawl_ts = lúc gửi), chạy nền tới khi stop.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
# shellcheck source=deploy/lib.sh
. "${ROOT}/deploy/lib.sh"
NS=compute
LOG="${HOME}/.cache/joblens"
mkdir -p "$LOG"
APP=stream_demo
STAMP_FILE="${LOG}/demo-live-stamp"
IMAGE_FILE="${LOG}/demo-live-image"
# Sau start: mọi lệnh (resume, rate, replay) dùng đúng image đã nạp, không build lại (deploy/lib.sh spark_image)
[ -f "$IMAGE_FILE" ] && export JOBLENS_SPARK_IMAGE="$(cat "$IMAGE_FILE")"

prefix() { echo "$1" | tr '_' '-'; }
running() {  # running JOB – tên pod đang Running của job (rỗng nếu không có)
  kubectl get pod -n "$NS" -l "joblens-spark-app-prefix=$(prefix "$1")" --field-selector=status.phase=Running \
    -o name 2>/dev/null | head -1
}
replay_jobs() { kubectl get jobs -n "$NS" -o name 2>/dev/null | grep '/tinix-replay-' || true; }

stop_replay() {
  local j
  # dừng cả tiến trình replay-tinix.sh chạy nền (nó theo dõi log của job): 17/12 job bị xóa thì tiến trình cũ ghi
  # "NotFound … Job lỗi" vào log, trông như replay mới hỏng
  pkill -f "deploy/data/replay-tinix.sh" 2>/dev/null || true
  for j in $(replay_jobs); do kubectl delete -n "$NS" "$j" --wait=false >/dev/null; done
}

start_job() {  # start_job JOB [tham số…] – chạy nền một job streaming (local mode), log ở ~/.cache/joblens
  local j="$1"; shift
  EXECUTORS=0 DRIVER_MEMORY=2g nohup bash deploy/spark/submit.sh "$j" "$@" >"${LOG}/demo-live-${j}.log" 2>&1 &
}
wait_running() {  # wait_running JOB – chờ pod Running (tối đa 5 phút)
  printf "    chờ %-24s" "$1"
  for _ in $(seq 1 150); do [ -n "$(running "$1")" ] && break; sleep 2; done
  if [ -n "$(running "$1")" ]; then echo "Running"; else echo "KHÔNG LÊN – xem ${LOG}/demo-live-${1}.log"; exit 1; fi
}

MAX_RATE=100  # 17/12: 200 tin/giây làm máy 11 GB hết RAM, Windows đứng (Spark + Trino + Grafana + replay cùng lúc)

start_replay() {  # start_replay RATE – gửi mọi tin 2026 (~42 nghìn) ở RATE tin/giây, chạy nền
  if [ "$1" -gt "$MAX_RATE" ]; then
    echo "    ${1} tin/giây quá sức máy demo (17/12 máy đứng ở 200) – dùng ${MAX_RATE}"
    set -- "$MAX_RATE"
  fi
  local log="${LOG}/demo-live-replay-$(date +%H%M%S).log"
  nohup bash deploy/data/replay-tinix.sh 0 "$1" >"$log" 2>&1 &
  ln -sf "$log" "${LOG}/demo-live-replay.log"  # luôn trỏ tới lần replay mới nhất
  echo "    replay ${1} tin/giây – bắt đầu gửi sau ~1 phút (log: ${LOG}/demo-live-replay.log)"
}

case "${1:-}" in
prepare)
  echo "==> 1/3 Tạm dừng Airflow (streaming và DAG không chạy cùng lúc trên máy 11 GB)"
  bash scripts/demo-mode.sh streaming
  echo "==> 2/3 Build và nạp image Spark (bỏ qua nếu đã có)"
  load_env
  unset JOBLENS_SPARK_IMAGE
  spark_image >"$IMAGE_FILE"
  echo "==> 3/3 Gửi đăng ký cảnh báo mẫu, xóa đăng ký nguoi-xem-… của các lần chạy trước"
  bash scripts/demo-job-alerts.sh subs
  bash scripts/demo-job-alerts.sh clear
  echo "Sẵn sàng. Mở Grafana: bash scripts/demo-ui.sh → http://localhost:3000/d/joblens-live"
  ;;
start)
  RATE="${2:-50}"
  [ -z "$(running "$APP")" ] || { echo "$APP đang chạy ($(running "$APP")) – chạy 'bash scripts/demo-live.sh stop' trước."; exit 1; }
  date +%Y%m%d%H%M%S >"$STAMP_FILE"
  # Nạp image một lần trước, khi chưa có pod Spark nào chiếm RAM (16/12: nạp song song đụng nhau ở container
  # k3d-joblens-tools; nạp lúc máy hết RAM thì bị giết – exit 137).
  echo "==> Kiểm tra image Spark (build/nạp nếu mã đã đổi, ~2 phút)"
  docker rm -f k3d-joblens-tools >/dev/null 2>&1 || true
  load_env
  unset JOBLENS_SPARK_IMAGE
  spark_image >"$IMAGE_FILE"
  export JOBLENS_SPARK_IMAGE="$(cat "$IMAGE_FILE")"
  echo "    image: ${JOBLENS_SPARK_IMAGE}"
  echo "==> Bật ứng dụng streaming: 3 truy vấn bronze_jobs, province_windows, job_alerts"
  start_job "$APP" --checkpoint-suffix "$(cat "$STAMP_FILE")"
  wait_running "$APP"
  echo "==> Chờ 45 giây cho Spark khởi tạo 3 truy vấn rồi mới gửi tin"
  sleep 45
  start_replay "$RATE"
  echo "Dashboard: http://localhost:3000/d/joblens-live (số liệu đổi sau ~20 giây). Dừng: bash scripts/demo-live.sh stop"
  ;;
rate)
  RATE="${2:?Thiếu tốc độ, ví dụ: bash scripts/demo-live.sh rate 100}"
  stop_replay
  sleep 2
  start_replay "$RATE"
  ;;
kill)
  echo "==> Giết ứng dụng streaming giữa lúc chạy (xóa pod – như máy chạy driver mất điện)"
  kubectl delete job -n "$NS" -l "joblens-spark-app-prefix=$(prefix "$APP")" --wait=false >/dev/null
  echo "Trên dashboard: ② về 0/3, ③④⑤ ngừng tăng; tin vẫn vào Kafka (①). Chạy lại: bash scripts/demo-live.sh resume"
  ;;
resume)
  [ -z "$(running "$APP")" ] || { echo "$APP đang chạy"; exit 1; }
  [ -f "$STAMP_FILE" ] || { echo "Chưa start lần nào – dùng start"; exit 1; }
  start_job "$APP" --checkpoint-suffix "$(cat "$STAMP_FILE")"
  wait_running "$APP"
  echo "Cả 3 truy vấn đọc tiếp từ offset trong checkpoint – ③ tăng vọt rồi về nhịp, ô \"Duplicates in bronze\" vẫn 0"
  ;;
stop)
  echo "==> Dừng replay và ứng dụng streaming"
  stop_replay
  for j in "$APP" bronze_jobs stream_province_windows stream_job_alerts; do  # kể cả job riêng còn sót
    kubectl delete job -n "$NS" -l "joblens-spark-app-prefix=$(prefix "$j")" --wait=false >/dev/null 2>&1 || true
  done
  echo "Đã gửi lệnh dừng. Bật lại Airflow khi xong demo: bash scripts/demo-mode.sh airflow"
  ;;
status)
  printf "%-24s %s\n" "$APP" "$(running "$APP" || true)"
  printf "%-24s %s\n" "replay" "$(replay_jobs | tr '\n' ' ')"
  bash scripts/demo-mode.sh status
  ;;
*)
  sed -n '2,18p' "$0"; exit 1 ;;
esac
