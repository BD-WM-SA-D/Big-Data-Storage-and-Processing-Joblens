#!/usr/bin/env bash
# Thí nghiệm "vì sao cần MongoDB": cùng câu hỏi của dashboard, đọc kết quả đã tính sẵn trong MongoDB so với tính lại
# từ bảng Iceberg qua Trino lúc truy vấn. Chỉ ĐỌC, không ghi bảng hay collection nào.
#
#   bash scripts/bench-serving.sh                 # REPEAT=20 lần đo + WARMUP=3 lần làm nóng mỗi truy vấn
#   REPEAT=30 bash scripts/bench-serving.sh
#
# Hai câu hỏi (đều là ô trên dashboard JobLens):
#   windows  – số tin mới theo tỉnh, cửa sổ 5 phút, 6 giờ gần nhất có dữ liệu
#              mongo_direct : find trên province_windows (job streaming ghi, index window_start + location_code)
#              trino_mongo  : cùng collection qua connector MongoDB của Trino (đường Grafana đang dùng)
#              trino_iceberg: tính lại từ silver.job_postings (first_seen_ts, location_codes) – cách làm nếu không có
#                             MongoDB. Silver do batch theo giờ cập nhật nên kém tươi hơn luồng; đây là cận dưới chi phí
#   salary   – top 10 tỉnh theo số tin, lương trung vị
#              mongo_direct / trino_mongo : analytics_salary_by_province (34 document, spark_analytics ghi)
#              trino_iceberg: tính lại từ silver (unnest tỉnh, approx_percentile)
#
# Đo: MongoDB đo trong mongosh ngay trong pod (không tính khởi động shell); Trino lấy thời gian từ
# system.runtime.queries (created → end: xếp hàng + phân tích + lập kế hoạch + chạy), không tính khởi động CLI.
# Trino chỉ giữ 100 truy vấn gần nhất trong system.runtime.queries → mỗi truy vấn chạy một khối rồi đọc số ngay.
set -euo pipefail
REPEAT="${REPEAT:-20}"
WARMUP="${WARMUP:-3}"
RUN="bs$(date +%s)"
NS=serving
URL=$(kubectl get secret joblens-mongo -n "$NS" -o jsonpath='{.data.JOBLENS_MONGO_URL}' | base64 -d)
COORD=$(kubectl get pod -n "$NS" -l app.kubernetes.io/component=coordinator --field-selector=status.phase=Running \
  -o jsonpath='{.items[0].metadata.name}')
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT

echo "==> MongoDB trực tiếp (mongosh trong pod, ${WARMUP} lần làm nóng + ${REPEAT} lần đo)"
read -r -d '' JS <<EOF || true
const N = ${REPEAT}, W = ${WARMUP};
const now = () => (typeof performance !== "undefined" ? performance.now() : Date.now());
function bench(f) { const xs = []; for (let i = 0; i < W + N; i++) { const t = now(); f(); const d = now() - t; if (i >= W) xs.push(d); } return xs; }
const last = db.province_windows.find({}, {window_start: 1}).sort({window_start: -1}).limit(1).toArray()[0];
const from = new Date(last.window_start.getTime() - 6 * 3600 * 1000);
print(JSON.stringify({
  window_from: from.toISOString(),
  docs: {province_windows: db.province_windows.estimatedDocumentCount(),
         analytics_salary_by_province: db.analytics_salary_by_province.estimatedDocumentCount(),
         windows_6h: db.province_windows.countDocuments({window_start: {\$gte: from}})},
  windows: bench(() => db.province_windows.find({window_start: {\$gte: from}},
                                                {_id: 0, window_start: 1, location_code: 1, postings: 1}).toArray()),
  salary: bench(() => db.analytics_salary_by_province.find({}, {_id: 0, name: 1, postings: 1, median_salary_vnd: 1})
                                                     .sort({postings: -1}).limit(10).toArray())
}));
EOF
kubectl exec -n "$NS" mongodb-0 -- mongosh --quiet "$URL" --eval "$JS" | tail -1 > "$TMP/mongo.json"
FROM=$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["window_from"].replace("T"," ").rstrip("Z"))' "$TMP/mongo.json")
echo "    cửa sổ từ ${FROM} UTC"

trino() { kubectl exec -i -n "$NS" "$COORD" -- trino --output-format=CSV "$@"; }

declare -A Q
Q[windows_trino_mongo]="SELECT '${RUN}-windows_trino_mongo' AS tag, window_start, location_code, postings
  FROM mongodb.joblens.province_windows WHERE window_start >= TIMESTAMP '${FROM}'"
Q[windows_trino_iceberg]="SELECT '${RUN}-windows_trino_iceberg' AS tag,
  from_unixtime(floor(to_unixtime(first_seen_ts) / 300) * 300) AS window_start, loc AS location_code, count(*) AS postings
  FROM iceberg.silver.job_postings CROSS JOIN UNNEST(location_codes) AS t(loc)
  WHERE source <> 'synthetic' AND first_seen_ts >= (SELECT max(first_seen_ts) FROM iceberg.silver.job_postings) - INTERVAL '6' HOUR
  GROUP BY 1, 2, 3"
Q[salary_trino_mongo]="SELECT '${RUN}-salary_trino_mongo' AS tag, name, postings, median_salary_vnd
  FROM mongodb.joblens.analytics_salary_by_province ORDER BY postings DESC LIMIT 10"
Q[salary_trino_iceberg]="SELECT '${RUN}-salary_trino_iceberg' AS tag, loc, count(DISTINCT job_uid) AS postings,
  approx_percentile(CAST(coalesce((salary_min_vnd + salary_max_vnd) / 2, salary_min_vnd, salary_max_vnd) AS double), 0.5)
    AS median_salary_vnd
  FROM iceberg.silver.job_postings CROSS JOIN UNNEST(location_codes) AS t(loc)
  WHERE source <> 'synthetic' GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 10"

echo "name,runs,p50_ms,p95_ms,max_ms" > "$TMP/trino.csv"
for name in windows_trino_mongo windows_trino_iceberg salary_trino_mongo salary_trino_iceberg; do
  echo "==> Trino ${name}"
  : > "$TMP/q.sql"
  for _ in $(seq $((WARMUP + REPEAT))); do printf '%s;\n' "${Q[$name]}" >> "$TMP/q.sql"; done
  trino < "$TMP/q.sql" > /dev/null
  trino --execute "SELECT '${name}', count(*), approx_percentile(ms, 0.5), approx_percentile(ms, 0.95), max(ms) FROM (
      SELECT date_diff('millisecond', created, \"end\") AS ms, row_number() OVER (ORDER BY created) AS i
      FROM system.runtime.queries
      WHERE query LIKE '%${RUN}-${name}%' AND query NOT LIKE '%system.runtime.queries%' AND state = 'FINISHED'
    ) AS q WHERE i > ${WARMUP}" | tr -d '"' >> "$TMP/trino.csv"
done

python3 - "$TMP/mongo.json" "$TMP/trino.csv" "$REPEAT" <<'PY'
import csv, json, statistics, sys
m = json.load(open(sys.argv[1]))
t = {r["name"]: r for r in csv.DictReader(open(sys.argv[2]))}
def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, round(p * (len(xs) - 1)))]
rows = []
for q in ("windows", "salary"):
    xs = m[q]
    rows.append((q, "mongo_direct", len(xs), statistics.median(xs), pct(xs, 0.95), max(xs)))
    for path in ("trino_mongo", "trino_iceberg"):
        r = t.get(f"{q}_{path}")
        if r:
            rows.append((q, path, int(r["runs"]), float(r["p50_ms"]), float(r["p95_ms"]), float(r["max_ms"])))
print(f"\nSố document: {m['docs']}  (cửa sổ 6 giờ từ {m['window_from']})")
print("\n| câu hỏi | đường đọc | số lần đo | p50 (ms) | p95 (ms) | max (ms) |")
print("|---|---|---|---|---|---|")
for q, path, n, p50, p95, mx in rows:
    print(f"| {q} | {path} | {n} | {p50:.1f} | {p95:.1f} | {mx:.1f} |")
PY
