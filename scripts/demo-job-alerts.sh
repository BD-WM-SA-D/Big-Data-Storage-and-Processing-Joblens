#!/usr/bin/env bash
# Thử job ghép cảnh báo việc làm (spark-jobs/stream_job_alerts.py) mà không cần app PTTKHT.
#
#   bash scripts/demo-job-alerts.sh subs    # gửi đăng ký mẫu vào app.alert_subscriptions.v1
#   bash scripts/demo-job-alerts.sh check   # đọc alerts.job_match.v1, kiểm hợp đồng job_match.v1, đếm theo đăng ký
#   bash scripts/demo-job-alerts.sh clear   # xóa mọi đăng ký nguoi-xem-… của các lần chạy trước (prepare tự gọi)
#   bash scripts/demo-job-alerts.sh add "kế toán" "Đà Nẵng" 15   # đăng ký do người xem chọn: từ khóa, tỉnh, lương
#                                     # tối thiểu (triệu); bỏ điều kiện nào thì để "" – có hiệu lực ở micro-batch sau
#
# Thứ tự (ba terminal):
#   T1  bash scripts/demo-job-alerts.sh subs
#   T1  bash deploy/spark/submit.sh stream_job_alerts            # chạy liên tục, Ctrl+C rồi xóa pod driver để dừng
#   T2  (đợi driver Running ~1 phút) bash deploy/data/replay-tinix.sh 3000 50
#   T3  (sau khi replay xong ~1 phút) bash scripts/demo-job-alerts.sh check
#
# Đăng ký mẫu đóng vai app (topic do PTTKHT ghi – ở đây chỉ để repo chạy được một mình, như replay thay crawler):
# hai bản trong fixture của repo joblens (sub-001 upsert, sub-002 delete) và ba bản "demo-…" cho dữ liệu Tinix.
# Đăng ký giữ trên topic compacted – gửi lại cùng subscription_id thì bản mới thay bản cũ, không sinh trùng.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"
NS=ingest
POD=joblens-dual-role-0
PY="${ROOT}/.venv/bin/python"
[ -x "$PY" ] || PY=python3

kafka() { kubectl exec -i -n "$NS" "$POD" -c kafka -- "$@"; }
send_tsv() {  # send_tsv FILE – gửi các dòng "key<TAB>json" vào topic đăng ký
  kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 \
    --topic app.alert_subscriptions.v1 --property parse.key=true --property "key.separator=$(printf '\t')" <"$1"
}

case "${1:-}" in
add)
  "$PY" - "${2:-}" "${3:-}" "${4:-}" <<'EOF' >/tmp/joblens-sub-add.tsv
import csv, json, sys, unicodedata
from datetime import datetime, timezone
from joblens_contracts import load_schema
import jsonschema

def fold(s):
    s = unicodedata.normalize("NFD", s.lower().replace("đ", "d"))
    return " ".join("".join(c for c in s if unicodedata.category(c) != "Mn").replace(".", " ").split())

def short(s):
    for p in ("thanh pho ", "tp "):
        s = s.removeprefix(p)
    return s

kw, place, salary = (a.strip() for a in sys.argv[1:4])
crit, label = {}, []
if kw:
    crit["keywords"] = [kw]
    label.append(f"từ khóa '{kw}'")
if place:
    want = short(fold(place))
    for r in csv.DictReader(open("dbt/seeds/locations_2025.csv", encoding="utf-8")):
        if want in {short(fold(r["name"]))} | {fold(a) for a in r["aliases"].split("|")}:
            crit["location_codes"] = [r["location_code"]]
            label.append(r["name"])
            break
    else:
        sys.exit(f"Không tìm thấy tỉnh '{place}' (xem cột name/aliases trong dbt/seeds/locations_2025.csv)")
if salary:
    crit["salary_min_vnd"] = int(float(salary.replace(",", ".")) * 1_000_000)
    label.append(f"lương ≥ {salary} triệu")
if not crit:
    sys.exit("Cần ít nhất một điều kiện: từ khóa, tỉnh hoặc lương")
sid = "nguoi-xem-" + datetime.now().strftime("%H%M%S")
sub = {"schema_version": "alert_subscription.v1", "subscription_id": sid, "user_id": "demo-nguoi-xem",
       "action": "upsert", "updated_ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
       "criteria": crit}
jsonschema.validate(sub, load_schema("alert_subscription.v1"))
print(f"{sid}\t{json.dumps(sub, ensure_ascii=False)}")
print(f"Đăng ký {sid}: " + " · ".join(label), file=sys.stderr)
EOF
  send_tsv /tmp/joblens-sub-add.tsv
  echo "Đã gửi. Cảnh báo khớp hiện trên dashboard JobLens – Live sau 1–2 micro-batch (cột \"đăng ký\")."
  ;;
clear)
  # Đọc cả topic đăng ký (compacted), tìm đăng ký nguoi-xem-… còn hiệu lực, gửi bản "delete" cho từng cái.
  # 17/12: 10 đăng ký của các lần chạy thử còn sống, cảnh báo của chúng lấn đăng ký giảng viên vừa tạo.
  kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 \
    --topic app.alert_subscriptions.v1 --from-beginning --timeout-ms 10000 2>/dev/null >/tmp/joblens-subs-all.jsonl || true
  "$PY" - /tmp/joblens-subs-all.jsonl <<'EOF' >/tmp/joblens-subs-clear.tsv
import json, sys
from datetime import datetime, timezone
from joblens_contracts import load_schema
import jsonschema

latest = {}
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    sid = m.get("subscription_id", "")
    if sid.startswith("nguoi-xem-"):
        latest[sid] = m  # topic theo thứ tự ghi → bản sau cùng thắng
now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
schema = load_schema("alert_subscription.v1")
n = 0
for sid, m in sorted(latest.items()):
    if m.get("action") != "upsert":
        continue
    d = {"schema_version": "alert_subscription.v1", "subscription_id": sid, "user_id": m["user_id"],
         "action": "delete", "updated_ts": now}
    jsonschema.validate(d, schema)
    print(f"{sid}\t{json.dumps(d)}")
    n += 1
print(f"Xóa {n} đăng ký nguoi-xem-… còn hiệu lực", file=sys.stderr)
EOF
  if [ -s /tmp/joblens-subs-clear.tsv ]; then send_tsv /tmp/joblens-subs-clear.tsv; fi
  echo "Xong. Đăng ký mẫu (sub-001, demo-…) giữ nguyên."
  ;;
subs)
  "$PY" - <<'EOF' >/tmp/joblens-subs.tsv
import json
from datetime import datetime, timezone
from joblens_contracts import fixture_path, load_schema
import jsonschema

now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
def demo(sid, user, **criteria):
    return {"schema_version": "alert_subscription.v1", "subscription_id": sid, "user_id": user,
            "action": "upsert", "updated_ts": now, "criteria": criteria}
subs = json.loads(fixture_path("alert_subscription.v1").read_text()) + [
    demo("demo-ke-toan-hcm", "demo-user-1", keywords=["kế toán"], location_codes=["79"]),
    demo("demo-python", "demo-user-2", keywords=["python"]),
    demo("demo-hn-tu-20-trieu", "demo-user-3", location_codes=["01"], salary_min_vnd=20_000_000),
]
schema = load_schema("alert_subscription.v1")
for s in subs:
    jsonschema.validate(s, schema)
    print(f"{s['subscription_id']}\t{json.dumps(s, ensure_ascii=False)}")
EOF
  send_tsv /tmp/joblens-subs.tsv
  echo "Đã gửi $(wc -l </tmp/joblens-subs.tsv) đăng ký (đúng hợp đồng alert_subscription.v1):"
  cut -f1 /tmp/joblens-subs.tsv | sed 's/^/  /'
  ;;
check)
  kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic alerts.job_match.v1 \
    --from-beginning --timeout-ms 15000 2>/dev/null >/tmp/joblens-alerts.jsonl || true
  "$PY" - /tmp/joblens-alerts.jsonl <<'EOF'
import collections, json, sys
from datetime import datetime
from joblens_contracts import load_schema
import jsonschema

schema = load_schema("job_match.v1")
msgs, bad = [], 0
for line in open(sys.argv[1], encoding="utf-8"):
    line = line.strip()
    if not line:
        continue
    m = json.loads(line)
    try:
        jsonschema.validate(m, schema, format_checker=jsonschema.FormatChecker())
    except jsonschema.ValidationError:
        bad += 1
    msgs.append(m)
if not msgs:
    sys.exit("alerts.job_match.v1 chưa có message – job stream_job_alerts đã chạy và replay đã gửi tin chưa?")
ids = collections.Counter(m["match_id"] for m in msgs)
per_sub = collections.Counter(m["subscription_id"] for m in msgs)
parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))
lag = sorted((parse(m["matched_ts"]) - parse(m["job_crawl_ts"])).total_seconds() for m in msgs)
q = lambda p: lag[min(len(lag) - 1, int(p * len(lag)))]
print(f"Message: {len(msgs)} · sai hợp đồng job_match.v1: {bad} · match_id khác nhau: {len(ids)} "
      f"(gửi lặp: {len(msgs) - len(ids)})")
print("Theo đăng ký:", ", ".join(f"{k} {v}" for k, v in per_sub.most_common()))
print(f"matched_ts − job_crawl_ts (s): p50 {q(0.5):.1f} · p95 {q(0.95):.1f} · max {lag[-1]:.1f}")
for m in msgs[:3]:
    print(" ", m["subscription_id"], "|", m["title"][:60], "|", m["matched_on"])
EOF
  ;;
*)
  sed -n '2,18p' "$0"; exit 1 ;;
esac
