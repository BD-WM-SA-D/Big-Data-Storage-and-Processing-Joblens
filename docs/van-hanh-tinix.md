# Vận hành: nạp toàn bộ Tinix trên cụm dev (08–09/12/2026; cập nhật 11/12 – bỏ trùng theo luật WM)

Nhật ký lần chạy đầu tiên toàn bộ pipeline với Tinix (~600 nghìn tin) trên máy dev (WSL 11 GB, k3d 3 node), các lỗi
gặp phải, cách sửa và lệnh chạy tiếp. Số liệu dưới đây là số **đo thật** từ output lệnh; chỗ chưa đo để `<cần đo>`.
Dùng làm nguồn cho `docs/thi-nghiem-tinix.md`, `deploy/compat.md` và `docs/report/bai-hoc-kinh-nghiem.md`.

## 1. Đã chạy xong

| Bước | Kết quả đo |
|---|---|
| Bronze, đường lô (`ingest_tinix --sink bronze`, từng năm) | 2022: 111.029 · 2023: 129.674 · 2024: 159.046 · 2025: 160.382 tin; tổng 560.131, `rows = ids` (không trùng) |
| Bronze, đường luồng (`replay-tinix.sh 0 200`) | 46.727 tin 2026 gửi vào `jobs.raw.tinix.v1`; `bronze_jobs --once` → `<cần đo: số dòng jobs.raw.tinix.v1 trong bronze>` |
| Silver (`silver_job_postings`) | tinix 560.131 · vietjobs 48.092 · synthetic 2.005 · itviec 536 · topcv 352 (trước luồng 2026) |
| Có tỉnh (Tinix) | 83,3 % → **95,6 %** sau khi sửa đọc địa chỉ đầy đủ |
| Có lương (Tinix) | 98,4 % |
| GX (`gx_silver`) | 14/15 → 15/15 sau khi sửa địa chỉ |
| Lịch sử (`silver_job_history`) | 612.270 phiên bản |
| Kỹ năng / đãi ngộ (`enrich_jobs --sources tinix`) | 462.717 dòng kỹ năng, 192.761 tin Tinix có ≥ 1 kỹ năng (34 %); 3.281.411 dòng đãi ngộ |
| Gold (dbt, lần 2) | `dim_company` 105.481 dòng (14,9 s); `mart_hiring_weekly` 1.802 dòng (43,3 s); các mart theo năm hỏng – mục 2.8 |
| Bỏ trùng (`dedup_jobs`, 11/12, 4 m 23 s) | 606.858 tin → trùng y hệt bỏ 63.811 → trùng mẫu bỏ 91.046 → **452.001 tin đại diện** (WM: 452.033). Theo năm: 2022 90.242 · 2023 99.356 · 2024 110.896 · 2025 109.012 · 2026 42.495 |
| dbt gold (11/12, lần 3) | staging xong (`int_unique_jobs` 500.981 dòng, 4,2 s); `mart_benefit_share_yearly` 8.452 dòng; `mart_salary_role_region` vượt 600 MB (count distinct) rồi Trino ngừng – mục 2.9 |
| Bảo trì Iceberg | 4 m 29 s (silver), 3 m 46 s (job_skills + job_benefits) |

Tỉ lệ kỹ năng 34 % thấp vì từ điển WM thiên về IT, Tinix trải mọi ngành – báo nhóm Web Mining.

## 2. Lỗi gặp phải và cách sửa

| # | Hiện tượng | Nguyên nhân | Sửa (commit) |
|---|---|---|---|
| 2.1 | `ClassNotFoundException S3AFileSystem`, `submit.sh` vẫn báo xong | Image không có Hadoop S3A; spark-submit cluster mode trả 0 cả khi job lỗi | Đọc parquet theo row group bằng Arrow; `submit.sh` kiểm trạng thái pod driver (6275679) |
| 2.2 | SeaweedFS khởi động lại giữa lúc nạp | Quá tải: nhiều driver + DAG Airflow chạy cùng lúc | Thử lại S3 (f894d65); tắt Airflow (`demo-mode.sh streaming`), nạp từng năm |
| 2.3 | Năm 2025: executor `OOMKilled` (exit 137) ở bước MERGE | `.cache()` giữ cả năm (~160 nghìn tin, văn bản dài) trong RAM executor 1 GB | `persist(DISK_ONLY)`, overhead 512m (83f079f) |
| 2.4 | `silver_job_postings` `OOMKilled` kể cả khi chia nhóm | Tràn bộ nhớ **ngoài heap** (worker Python của UDF chuẩn hóa, bộ đệm giải nén Parquet), không phải heap | `--chunks` (055b4a8, 3472e4d); chạy với heap 1536m + overhead 1536m |
| 2.5 | Trino bị giết (137) khi đọc silver | UPDATE `is_active` sau MERGE ghi lại cả bảng (merge-on-read → một dòng xóa cho mỗi tin) | Compaction; tính `is_active` ngay khi MERGE (eb06b53) |
| 2.6 | GX hỏng: 15,43 % tin không có tỉnh (ngưỡng ≤ 10 %) | Tinix ghi địa chỉ đầy đủ ("… - Quận 1 - TP. Hồ Chí Minh"), code chỉ tách theo dấu phẩy | Đọc địa chỉ từ phải sang trái, có chặn nhầm "Phường Hiệp Bình Phước" → Bình Phước (eb06b53) |
| 2.7 | DAG: `enrich_jobs` hỏng `CAST_INVALID_INPUT '""'`; Airflow vẫn dùng image cũ | Tham số bị `shlex.quote` trước khi Airflow render template có nháy đơn; Variable image chỉ đổi khi chạy lại `deploy/airflow/install.sh` | Template chỉ dùng nháy kép; bộ nhớ cho task nặng; `--sources` không xóa bảng của nguồn khác (a4b3b21) |
| 2.8 | `dbt_build_gold`: `EXCEEDED_LOCAL_MEMORY_LIMIT` 600 MB ở `mart_benefit_share_yearly`, sau đó Trino "Connection refused" | (a) dbt chạy song song `spark_analytics`; (b) Trino không lưu tạm CTE – mart theo năm chạy lại phép nối silver × kỹ năng/đãi ngộ nhiều lần cùng lúc, bỏ trùng sau khi nối 3,28 triệu dòng | DAG tuần tự; bảo trì cả job_skills/job_benefits; bảng trung gian `staging.int_*_job_counts` tính phần nặng một lần (commit này) |
| 2.9 | `mart_salary_role_region`: `EXCEEDED_LOCAL_MEMORY_LIMIT` (MarkDistinct 367 MB), sau đó Trino "Connection refused" | `count(distinct job_uid)` trên 8 grouping set với ~600 nghìn tin (tách theo tỉnh) | Bỏ distinct: nhóm có tỉnh đếm mọi dòng, nhóm 'ALL' tỉnh chỉ dòng tỉnh đầu tiên của tin (commit này) |
| 2.10 | Sau khi sửa 2.9: dbt xanh ở một lần chạy (try 4, PASS=70, 11/12 17:35) nhưng lần chạy sau Trino lại "Connection refused" giữa `mart_skill_demand_monthly` – không có lỗi truy vấn nào trước đó | Pod Trino bị **OOMKilled** (exit 137, 33 lần khởi động lại tính đến 11/12 18:41): tràn bộ nhớ **ngoài heap** – limit 2304Mi chỉ chừa ~0,9 GB ngoài heap 1400M | limit 3 GiB (giữ heap), `MALLOC_ARENA_MAX=2`; dbt thử lại 3 lần cách 3 phút (commit này) |
| 2.11 | Sau khi sửa 2.10: dbt xanh (1 m 28 s, không còn Trino khởi động lại) nhưng `spark_analytics` hỏng sau 17 phút: executor `OOMKilled` 4 lần | `job_rows` cache cả dòng silver (mô tả, yêu cầu, quyền lợi) – Spark không bỏ cột thừa của DataFrame đã cache; executor mặc định 1g + 384m | Chọn 5 cột trước khi cache; `spark_analytics` dùng `HEAVY_MEMORY` (commit này) |
| 2.12 | `test-exactly-once.sh … kill`: "lúc sập: bronze đã ghi 0/3000" rồi "replay lỗi"; pod `tinix-replay-*` OOMKilled | (a) `read_live` đọc cả năm 2026 với mọi cột văn bản vào RAM rồi mới cắt `limit`; (b) replay build lại image ~2 phút nên đồng hồ "giết sau 20 s" chạy khi chưa có tin nào | Đọc hai lượt (id trước, văn bản theo row group sau); test chờ tin đầu vào bronze rồi mới tính giờ (commit này) |

Bài học cho báo cáo (viết đầy đủ sau):
- Giới hạn thật là bộ nhớ ngoài heap Java (Python, Arrow, giải nén), không phải heap – tăng `memoryOverhead`, giảm heap.
- Merge-on-read rẻ khi ghi nhưng đắt khi đọc: một UPDATE toàn bảng sinh hàng trăm nghìn dòng xóa – cần compaction.
- Cổng chất lượng (GX) bắt được lỗi chuẩn hóa địa chỉ, không phải thiếu dữ liệu – sửa code, không hạ ngưỡng.
- Kafka tách nơi gửi và nơi đọc: replay chạy khi job streaming chưa bật, dữ liệu chờ trong topic rồi được đọc sau.

## 3. Chạy tiếp (theo thứ tự)

Mọi lệnh ở gốc repo trong WSL. Mỗi bước xong (đạt điều kiện) mới làm bước sau.

```bash
# 3.0 Bật cụm (nếu đã tắt) – đợi 2–3 phút rồi kiểm pod
k3d cluster start joblens
kubectl get pods -A | grep -vE "Running|Completed"      # đạt: không còn dòng nào ngoài tiêu đề

# 3.1 Lấy code mới, triển khai lại Airflow (build image Spark + dbt theo commit mới, nạp DAG mới)
git pull
bash deploy/airflow/install.sh                          # đạt: in "Image của DAG: joblens/spark-jobs:0.1.0-<commit mới>"

# 3.2 Tắt Airflow để chạy tay bước nặng đầu tiên
bash scripts/demo-mode.sh streaming

# 3.3 Bỏ trùng theo luật WM (lần đầu tính cả kho ~606 nghìn tin; lần sau tự bỏ qua nếu silver không đổi)
time DRIVER_MEMORY=1g EXECUTOR_MEMORY=1g EXECUTOR_OVERHEAD=2g bash deploy/spark/submit.sh dedup_jobs
#   đạt: Succeeded và dòng log "wm-tinix-clean@… – Tinix N tin; bỏ trùng y hệt … → còn …; bỏ trùng mẫu … → còn M tin"
#   M phải gần 452.033 (WM trước bước lọc tin ngắn); lệch vài trăm là do khác biệt ghi ở mục 3.6

# 3.4 Kiểm tra số theo năm so với báo cáo WM (mục 2.3: 90.229 · 99.347 · 110.883 · 109.003 · 42.478 sau cả lọc tin ngắn)
bash scripts/trino.sh "SELECT year(coalesce(p.posted_date, cast(p.first_seen_ts AS date))) AS yr, count(*) AS rows, count_if(d.dup_group_id = p.job_uid) AS unique_jobs FROM iceberg.silver.job_postings p JOIN iceberg.silver.job_dedup d ON d.job_uid = p.job_uid WHERE p.source = 'tinix' GROUP BY 1 ORDER BY 1"

# 3.5 Bật Airflow, chạy cả pipeline: Airflow → joblens_pipeline → Trigger (mining_full_refresh = false)
bash scripts/demo-mode.sh airflow
bash scripts/demo-ui.sh                                 # để terminal này mở; mở http://localhost:8082
#   Graph phải là một đường: silver_job_postings → silver_job_history → gx_validate_silver → dedup_jobs → enrich_jobs
#   → dbt_build_gold → spark_analytics → iceberg_maintenance. Đạt khi 8 ô xanh, log dbt_build_gold kết thúc "ERROR=0".
#   Nếu run cũ còn đỏ: bấm ô đỏ → Clear Task Instance → bật Downstream → Confirm.

# 3.6 Kiểm tra kết quả
bash scripts/trino.sh "SELECT p.source, count(DISTINCT p.job_uid) AS jobs, count(DISTINCT s.job_uid) AS with_skills FROM iceberg.silver.job_postings p LEFT JOIN iceberg.silver.job_skills s ON p.job_uid = s.job_uid GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT source, count(*) AS rows, count_if(is_active) AS active, round(100.0 * count_if(cardinality(location_codes) > 0) / count(*), 1) AS pct_location FROM iceberg.silver.job_postings GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT kafka_topic, count(*) AS rows, count(DISTINCT source_job_id) AS ids FROM iceberg.bronze.jobs_raw WHERE source = 'tinix' GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT year, sum(total_jobs) AS jobs FROM iceberg.staging.int_job_totals GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT year, skill_id, job_count, round(share * 100, 1) AS pct, yoy_significant FROM iceberg.gold.mart_skill_demand_yearly WHERE year = 2025 AND category_source = 'ALL' ORDER BY share DESC LIMIT 15"
```

Đạt khi: mọi nguồn trừ `synthetic` có `with_skills` > 0; `tinix` có ~46.727 tin `active`; bronze có hai dòng
(`backfill.tinix` 560.131 và `jobs.raw.tinix.v1` với `rows = ids`); `int_job_totals` theo năm gần số WM ở 3.4;
truy vấn cuối trả 15 kỹ năng.

Khác biệt có chủ ý với số WM (ghi vào báo cáo, không phải lỗi):
- WM bỏ thêm 93 tin quá ngắn (lọc chất lượng, không phải trùng) – BD không áp.
- Trùng y hệt: WM giữ tin đứng trước trong file, BD giữ `id` nhỏ nhất – số tin bỏ như nhau, đại diện có thể khác.
- BD so văn bản đã che SĐT/email (che khi nạp), WM so trước khi che – vài tin chỉ khác nhau ở SĐT bị gộp thêm.
- Bronze có ít hơn bản gốc 20 tin (606.858 so với 606.878): `ingest_tinix` bỏ tin không có tiêu đề khi đọc; từ 11/12 log in `skipped_no_title` – `<cần đo: chạy lại ingest một năm để xác nhận đủ 20>`.

### Nếu hỏng

| Hiện tượng | Làm |
|---|---|
| Task Airflow đỏ | Ô đỏ → Logs → chép ~30 dòng cuối (không chép phần mô tả pod) |
| dbt "Connection refused" | `kubectl get pod -n serving` và `kubectl describe pod -n serving -l app.kubernetes.io/component=coordinator \| grep -A5 "Last State"` |
| Job Spark chạy tay `OOMKilled` | Thêm `EXECUTOR_OVERHEAD=2g` (Python nặng) hoặc `EXECUTOR_MEMORY=2g` (nếu log là `java.lang.OutOfMemoryError`) |
| Muốn dừng DAG giữa chừng | Run đang chạy → ✓/✗ → Mark as failed; rồi `bash scripts/demo-mode.sh streaming` |
| `dedup_jobs` bị `OOMKilled` | `EXECUTOR_OVERHEAD=2560m EXECUTOR_MEMORY=768m` (phần Python chuẩn hóa văn bản ăn bộ nhớ ngoài heap) |

Lệnh chạy tay từng job (Airflow tắt bằng `bash scripts/demo-mode.sh streaming`, bật lại bằng `... airflow`):

```bash
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh silver_job_postings --chunks 4
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh silver_job_history
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh gx_silver
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1g EXECUTOR_OVERHEAD=2g bash deploy/spark/submit.sh dedup_jobs --full
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1g EXECUTOR_OVERHEAD=2g bash deploy/spark/submit.sh enrich_jobs
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh maintenance_iceberg
```

## 3b. Giám sát (Prometheus, 11/12/2026)

```bash
bash deploy/monitoring/install.sh      # cài thêm Prometheus + kube-state-metrics + node-exporter; in "SUCCESS" của promtool
bash scripts/demo-ui.sh                # Prometheus http://localhost:9090/alerts
```

Sáu cảnh báo, mỗi cái ứng với một lỗi đã gặp ở mục 2: `PodOOMKilled` (2.3, 2.4, 2.10, 2.11, 2.12),
`PodRestartingOften` (2.10 – Trino 33 lần), `ContainerMemoryNearLimit`, `ComputePodFailed`, `ServiceDown` (2.2, 2.8),
`NodeMemoryLow`. Không có Alertmanager – xem ở trang `/alerts` hoặc Grafana (datasource Prometheus). Kiểm thử cảnh báo
bật thật (11/12/2026 23:39): ngay sau khi cài, `ComputePodFailed` **FIRING (19)** – 19 pod Failed còn giữ lại trong
`compute` từ các lần chạy lỗi trước (replay OOMKilled, `spark_analytics`, dbt). Xóa bằng
`kubectl delete pod -n compute --field-selector=status.phase=Failed` → trang `/alerts` về INACTIVE cả 6 cảnh báo, giữ
nguyên sau một lần chạy DAG 8/8 xanh (12/12 00:12). Chưa thử ép `PodOOMKilled` bật: `<cần đo>`.

**Giám sát luồng (14/12/2026).** Ba cảnh báo nhóm `joblens-streaming` và dashboard *JobLens – Streaming*:
- Kafka Exporter (bật trong `deploy/kafka/kafka-cluster.yaml`) cho offset cuối mỗi partition → số tin vào mỗi giây.
- Driver Spark mở `/metrics/prometheus` (cổng 4040, `bronze_jobs.build_session`) và được scrape nhờ annotation
  `prometheus.io/*` (`deploy/spark/submit.sh`); query có tên cố định (`bronze_jobs`, `province_windows`) nên tên số
  đo cố định, ví dụ `metrics_joblens_driver_spark_streaming_bronze_jobs_inputRate_total_Value`.
- Spark **không** commit offset về Kafka, nên không có "lag theo consumer group": cảnh báo so tốc độ tin vào topic với
  tốc độ Spark xử lý (`StreamFallingBehind`), báo khi có tin vào mà không job nào đọc (`KafkaDataNotConsumed`) và khi
  micro-batch lâu hơn trigger (`StreamBatchSlow`). Cài lại: `bash deploy/kafka/install.sh && bash deploy/monitoring/install.sh`.

## 4. Còn lại (cập nhật 11/12/2026)

1. ~~Phase G~~ – xong (`thi-nghiem-tinix.md` G8, G9). ~~compat.md~~ – xong. ~~AGENTS mẫu ở `joblens`~~ – xong (PR #8).
2. ~~Đo `spark_analytics` sau khi lấy mẫu mô hình~~ – 20 m 28 s → 17 m 50 s (`thi-nghiem-tinix.md` mục 3); tìm bước
   chậm bằng log `bước <tên>: N s` của lần chạy tới: `<cần đo>`.
3. ~~Thấy cảnh báo Prometheus bật thật~~ – `ComputePodFailed` FIRING (19) rồi về INACTIVE (mục 3b).
4. Báo cáo môn: mục 1–2 bản nháp ở `docs/report/`, còn lại mục 3 (triển khai) và tổng kết.
