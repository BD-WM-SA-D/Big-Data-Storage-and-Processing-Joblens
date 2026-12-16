<!-- LIÊN QUAN: Web-mining-joblens/tinix/clean.py, Web-mining-joblens/docs/danh-gia-wm.md – đổi cách làm sạch hay bộ trích thì xem lại -->
# Thí nghiệm G: nền tảng trên dữ liệu Tinix (~600 nghìn tin)

Từ 06/12/2026 dữ liệu chính là Tinix ([ADR 0002](adr/0002-tinix-du-lieu-chinh.md)). Thí nghiệm F (888 tin crawl) cho
thấy đường đi đúng; thí nghiệm này hỏi nền tảng **có chịu được cỡ dữ liệu lớn hơn ~500 lần** không, và mỗi lựa chọn
lưu trữ/xử lý được bao nhiêu. Mọi số để `<cần đo>` tới khi chạy – không điền số ước.

## 1. Câu hỏi

| # | Câu hỏi | Đo bằng | Đạt khi |
|---|---|---|---|
| G1 | **Nạp lô:** Spark đọc parquet → bronze mất bao lâu, ghi bao nhiêu file/byte? Chạy lại có sinh trùng không? | log `ingest_tinix` (số dòng chèn), `bronze.jobs_raw$files`, chạy lại lần hai | lần hai chèn 0 dòng |
| G2 | **Không mất dữ liệu:** số tin parquet (năm 2022–2025, có tiêu đề) = số dòng bronze `backfill.tinix` + số dòng hỏng | đếm parquet (pyarrow) vs Trino | chênh 0 |
| G3 | **Chuẩn hóa trên dữ liệu mọi ngành:** độ phủ lương, tỉnh, cấp bậc, kinh nghiệm | `report-real-ingest.sh` mục 4 (thêm `tinix`), GX | GX đạt; độ phủ ghi lại, so với VietJobs |
| G4 | **Làm giàu phân tán:** `enrich_jobs` xử lý bao nhiêu tin/giây; tăng số phần (`--partitions`) và executor thì nhanh lên thế nào | log `enrich_jobs` (tin/s), Spark UI | đường cong tốc độ theo số lõi; chạy tăng dần chỉ xử lý tin mới |
| G5 | **Đường luồng:** replay tin 2026 ở 50/200/500 tin/giây – độ trễ tới bronze, lag của consumer | `replay-tinix.sh`, Grafana (Kafka lag), `benchmark-batch-vs-streaming.sh` | trễ p95 < 60 s ở 200 tin/giây – **16/12: 21,2 s ✅**; 50 / 400 tin/giây: 22,2 / 19,3 s ([kết quả](../benchmarks/batch_vs_streaming.md) Lần 3) |
| G6 | **Bố cục Iceberg ở cỡ lớn:** đọc gold theo năm khi silver có/không sắp xếp, có/không `bucket(16, job_uid)` | `bench-layout.sh` trên bảng Tinix | số file đọc giảm, thời gian truy vấn ghi lại |
| G8 | **Chịu lỗi streaming:** giết driver `bronze_jobs` giữa lúc replay (kill), và tự sập đúng sau commit Iceberg trước checkpoint (crash) | `scripts/test-exactly-once.sh … kill` / `… crash` | bronze ghi thêm = số message replay, 0 dòng trùng; kịch bản crash có ≥ 1 batch "bỏ qua" |
| G9 | **Phục hồi bảng bằng snapshot:** xóa nhầm nửa bảng gold rồi rollback | `scripts/demo-time-travel.sh` | số dòng sau rollback = trước lỗi |
| G10 | **Bucketing có tác dụng không:** silver phân vùng `bucket(16, job_uid)`, nhưng join theo `job_uid` có bỏ được shuffle không (storage-partitioned join của Iceberg) | `spark-jobs/bench_bucketing.py` – hai bảng `lab.spj_*` cùng `bucket(16, job_uid)`, so tắt/bật SPJ | kế hoạch SPJ có 0 Exchange theo `job_uid` (tắt: 2), cùng kết quả; thời gian và MB shuffle ghi lại |
| G11 | **Vì sao cần MongoDB:** đọc kết quả tính sẵn (MongoDB) so với tính lại từ Iceberg qua Trino cho cùng ô dashboard | `scripts/bench-serving.sh` (p50/p95 của 20 lần đo, sau 3 lần làm nóng) | ghi lại tỉ lệ; MongoDB trực tiếp nhanh hơn tính lại từ silver |
| G12 | **Giám sát luồng:** Prometheus thấy tin vào Kafka và tốc độ xử lý của Spark; cảnh báo bật khi tin vào mà không có job đọc | Kafka Exporter + `/metrics/prometheus` của driver; dashboard *JobLens – Streaming* | có số đo của `bronze_jobs` trên dashboard; `KafkaDataNotConsumed` FIRING khi replay mà không bật `bronze_jobs`, về INACTIVE khi bật |
| G14 | **Mất node giữa lúc chạy luồng:** tắt cả một node k3d 60 giây giữa lúc replay – node chạy driver `bronze_jobs`, hoặc node chạy Kafka broker khi driver bị PVC checkpoint giữ ở server | `scripts/test-exactly-once.sh 3000 50 20 node` | bronze ghi thêm = số message, 0 trùng; ghi thời gian node tắt, tới khi Ready, bắt kịp. **16/12 13:32 – ĐẠT:** dừng node Kafka (agent-0) 66 s, Ready lại sau 70 s; lúc dừng đã ghi 1.600/3.000; driver tự chạy tiếp không cần khởi động lại; 3.000/3.000, 0 trùng, bắt kịp 6 s |
| G15 | **Cảnh báo việc làm theo luồng:** tin mới × đăng ký của người dùng → `alerts.job_match.v1` (ADR 0001 D4b) | `stream_job_alerts.py`, `scripts/demo-job-alerts.sh` | mọi message đúng hợp đồng `job_match.v1`; mỗi đăng ký demo có cảnh báo; `matched_ts − job_crawl_ts` p95 ≤ 5 phút (NFR của app). **16/12 ~14:55 – ĐẠT:** replay 3.000 tin Tinix 2026 ở 50 tin/s, 4 đăng ký hiệu lực → 565 cảnh báo, 0 sai hợp đồng, 0 gửi lặp (565 `match_id` khác nhau); `demo-hn-tu-20-trieu` 398 · `demo-ke-toan-hcm` 100 · `demo-python` 53 · `sub-001` 14; trễ p50 63,3 s · p95 85,4 s · max 95,2 s |
| G13 | **GraphFrames:** tỉnh nào là đầu mối của công ty tuyển nhiều nơi, các tỉnh tụ thành cụm nào | `spark-jobs/graph_provinces.py` (đỉnh 34 tỉnh, cạnh ≥ 20 công ty chung) | chạy đủ 6 thuật toán (`failed` rỗng); top PageRank, số cộng đồng, cặp khác vùng ghi lại; **16/12:** ngưỡng 20 → mật độ 0,73, 1 cụm; ngưỡng 100 → hình sao hai tâm TP.HCM – Hà Nội, vẫn 1 cộng đồng ([kết quả](../benchmarks/graph_provinces.md)) |
| G7 | **Gold theo năm khớp WM:** top kỹ năng theo ngành và năm, xu hướng 2022 → 2025 | `gold.mart_skill_demand_yearly` vs `docs/danh-gia-wm.md` của WM | cùng chiều với WM ở các kỹ năng WM gọi là "tăng/giảm" (khác biệt do ngành công ty ≠ ngành phân loại – ghi rõ) |

## 2. Cách chạy

| # | Terminal | Lệnh | Thành công khi |
|---|---|---|---|
| 1 | T1 | `bash deploy/data/upload-tinix.sh` | in các file parquet và `→ s3://joblens/raw/tinix/part-000.parquet` |
| 2 | T1 | `bash deploy/kafka/install.sh` | có topic `jobs.raw.tinix.v1` (`kubectl get kafkatopic -n ingest`) |
| 3 | T1 | `DRIVER_MEMORY=3g bash deploy/spark/submit.sh ingest_tinix --sink bronze` | log `Tinix → lake.bronze.jobs_raw: {... 'inserted': N ...}` (G1, G2) |
| 4 | T1 | chạy lại bước 3 | `'inserted': 0` (G1) |
| 5 | T1 | `DRIVER_MEMORY=3g bash deploy/spark/submit.sh silver_job_postings` rồi `… silver_job_history`, `… gx_silver` | GX đạt (G3) |
| 6 | T1 | `DRIVER_MEMORY=3g bash deploy/spark/submit.sh enrich_jobs` | log `kỹ năng: … dòng, … tin/s; đãi ngộ: …` (G4) |
| 7 | T2 | `bash deploy/spark/submit.sh bronze_jobs --trigger "10 seconds"` | micro-batch đều |
| 8 | T1 | `bash deploy/data/replay-tinix.sh 0 200` | gửi hết tin 2026 (G5) |
| 9 | trình duyệt | Airflow → Trigger `joblens_pipeline` | 7 task xanh; `enrich_jobs` chỉ xử lý tin 2026 vừa vào (G4 tăng dần) |
| 10 | T1 | `bash scripts/trino.sh "SELECT * FROM iceberg.gold.mart_skill_demand_yearly WHERE category_source = 'ALL' AND yoy_significant ORDER BY abs(yoy_change) DESC LIMIT 20"` | danh sách kỹ năng tăng/giảm có ý nghĩa (G7) |
| 11 | T1 (dừng streaming ở T2 trước: Ctrl+C rồi `kubectl delete pod -n compute -l spark-role=driver`) | `bash scripts/test-exactly-once.sh 3000 50 20 kill` rồi `bash scripts/test-exactly-once.sh 3000 50 20 crash` (streaming phải đang tắt) | cả hai in "ĐẠT" (G8) |
| 12 | T1 | `bash scripts/demo-time-travel.sh gold.mart_skill_demand_yearly` | "ĐẠT: bảng về đúng trạng thái trước lỗi" (G9) |

## 3. Kết quả

Lần chạy 08–11/12/2026 trên máy dev (WSL 11 GiB, k3d 3 node); quá trình và lỗi gặp phải ở
[`van-hanh-tinix.md`](van-hanh-tinix.md). Chỗ còn `<cần đo>` là chưa đo – không điền số ước.

| # | Kết quả | Đạt? |
|---|---|---|
| G1 | bronze `backfill.tinix` 560.131 dòng = 560.131 id (2022: 111.029 · 2023: 129.674 · 2024: 159.046 · 2025: 160.382), nạp từng năm; năm 2025 lần đầu executor OOMKilled, sửa bằng `persist(DISK_ONLY)` + overhead. Chạy lại lần hai: `<cần đo: 'inserted' của lần chạy lại>`; thời gian mỗi năm `<cần đo>` | một phần |
| G2 | parquet 2022–2025 (bản gốc, theo báo cáo WM) 560.142 tin; bronze 560.131 – chênh 11 = tin không có tiêu đề bị bỏ khi đọc (`<cần đo: log skipped_no_title>`) | `<cần đo>` |
| G3 | GX lần đầu 14/15 – `has_location` 15,43 % thiếu (ngưỡng 10 %): lỗi đọc địa chỉ đầy đủ, sửa code → Tinix có tỉnh 83,3 % → 95,6 % (94,1 % khi có cả tin 2026), GX 15/15. Có lương 98,4 % | ✅ |
| G4 | DAG chạy toàn bộ (11/12): `enrich_jobs` ~18 phút cho toàn bộ kho (~656 nghìn tin không synthetic ⇒ ~600 tin/s, 1 executor 1g + 2g overhead). Tinix có ≥ 1 kỹ năng: 213.896/606.858 tin (35 %). Đường cong theo số executor `<cần đo>`; lượt tăng dần `<cần đo>` | một phần |
| G5 | replay toàn bộ 46.727 tin 2026 ở 200 tin/s; `bronze_jobs --once` đọc lại từ Kafka sau đó: 46.727 dòng, `rows = ids`. Độ trễ p95 (16/12, N=5.000, trigger 10 s): 22,2 / 21,2 / 19,3 s ở 50 / 200 / 400 tin/giây, độ đúng 0 | ✅ |
| G6 | Không chạy trên Tinix: bố cục chỉ đo trên dữ liệu trước Tinix (15/11, [`layout_iceberg.md`](../benchmarks/layout_iceberg.md) lần 1) – giới hạn | ⬜ |
| G7 | 2025, mọi ngành: Excel 14,5 % (yoy có ý nghĩa), tin học văn phòng 11,4 %, Word 9,6 %, AutoCAD 5,9 %, Photoshop 3,1 %, phân tích dữ liệu 2,3 %, Canva 1,4 %, CapCut 1,2 %. So với WM (Excel 12,1 % → 14,3 % 2022 → 2025): cùng chiều; đối chiếu theo ngành `<cần đo>` | một phần |
| G8 | kill (giết driver sau 20 s, đã ghi 2.200/3.000): bronze ghi thêm 3.000 = 3.000 message, 0 trùng, bắt kịp 151 s. crash (tự sập sau commit, đã ghi 1.200/3.000): 3.000 = 3.000, 0 trùng, **1 batch bỏ qua vì đã ghi**, bắt kịp 172 s | ✅ |
| G9 | `gold.mart_skill_demand_yearly` 21.939 dòng → DELETE nhầm 10.876 (còn 11.063) → `FOR VERSION AS OF` snapshot cũ đọc đủ 21.939 → `rollback_to_snapshot` về 21.939 trong 1,9 giây (chỉ đổi con trỏ metadata). Hai lần chạy đầu hỏng ở cú pháp truy vấn của script (`$snapshots` cần nháy kép; `summary[...]` lỗi khi thiếu khóa) – đã sửa | ✅ |

Cả pipeline (8 task, DAG tuần tự) lần đầu xanh trọn trên dữ liệu Tinix: 44 phút 37 giây (11/12/2026 20:38 → 21:23):
silver 1 m 16 s · history 35 s · GX ~2 m · dedup 37 s · enrich ~18 m · dbt 1 m 29 s · spark_analytics ~17 m ·
bảo trì ~3 m 24 s. Bỏ trùng theo luật WM: 452.001 tin đại diện (WM 452.033).

Lần chạy thường sau đó (11/12 22:20 → 22:58, có 6.000 tin replay của thử chịu lỗi): **38 phút 12 giây**. Phần tăng
dần chạy đúng – `enrich_jobs` 1 m 33 s (so với ~18 m khi tính lại toàn bộ). `spark_analytics` 20 m 28 s là phần lớn
nhất vì CrossValidator của MLlib fit 12 mô hình trên toàn bộ tin có lương mỗi lần chạy → từ commit sau, mô hình huấn
luyện trên mẫu băm 100 nghìn tin (`MODEL_MAX_ROWS`).

Lần chạy thường sau khi lấy mẫu (11/12 23:42 → 12/12 00:10, image commit `ac6ce7e`/`e47082e`): **27 phút 58 giây**,
8/8 xanh: silver 1 m 32 s · history 39 s · GX 2 m 05 s · dedup 47 s · enrich 1 m 22 s · dbt 1 m 46 s ·
spark_analytics **17 m 50 s** · bảo trì 1 m 46 s. Mart theo năm (chỉ Tinix): 2022 90.242 · 2023 99.356 · 2024 110.896 ·
2025 109.012 · 2026 42.495 – khớp bước bỏ trùng.

Nhận xét trung thực: lấy mẫu mô hình chỉ bớt 2 m 38 s (20 m 28 s → 17 m 50 s, −13 %) – MLlib **không** phải phần chính
của `spark_analytics`. Phần lớn tổng thời gian giảm (38 → 28 phút) đến từ các task khác (silver, history, dedup) không
còn 6.000 tin replay để xử lý. Từ commit sau, job in thời gian từng bước (`bước <tên>: N s`, và `step_seconds` trong
`analytics_runs`) để tìm bước chậm.

Lượt scheduled 12/12 16:04 (image `0.1.0-384b936`, 8/8 xanh, 30 m 47 s; `spark_analytics` 19 m 29 s): `salary_model`
**403,2 s**, sáu bước còn lại mỗi bước < 10 s. Bước mô hình kết thúc 16:23:30, tức ~9 phút sau khi task bắt đầu
(16:14:30) và ~10,5 phút trước khi task kết thúc (16:33:59) – phần sau `analyze` (lưu kế hoạch thực thi, ghi MongoDB,
dừng Spark) chưa được đo: `<cần đo>`. Sửa: mô hình chỉ huấn luyện lại sau 24 giờ (`--model-every-hours`, đọc lần gần
nhất trong `analytics_runs`); đo thêm `upload_plans`, `write_mongo` và từng collection MongoDB.

Lượt manual 12/12 17:08 (code 3d9d4db + adecf9d, image `<cần đo: tag in ra bởi install.sh>`, 8/8 xanh, **19 m 17 s**): mô hình bỏ qua (lần gần nhất 09:14 UTC),
`spark_analytics` **11 m 25 s**: `cache_jobs` 24,9 s · `upload_plans` 6,2 s · `write_mongo` 528,6 s, trong đó
`salary_by_province` 526,5 s (34 document), `level_region_pivot` 0,4 s, `ingest_hourly` 1,6 s. Nguyên nhân: một `agg`
gộp `countDistinct` với `percentile_approx` (bài học 2.6) – tách thành ba phép tổng hợp, cục bộ 75,9 s → 8,8 s.

Lượt manual 12/12 18:03 (code 7937c26, đã tách phép tổng hợp): `spark_analytics` vẫn ~12 phút – `salary_by_province`
**565,2 s** (một stage 2 task × ~280 s); các bước khác: `cache_jobs` 23,9 s · `cache_job_locations` 9,2 s · `pivot`
17,1 s · `skew` 2,1 s · `activity_join` 24,1 s · `statistics` 9,9 s · `upload_plans` 6,6 s. Giả thuyết Expand sai
một phần: tái hiện đúng cấu hình cụm (31 partition, 1 lõi) thấy nguyên nhân là ba window chồng lên kế hoạch lười –
292,8 s; tính trước 34 dòng rồi áp window: 11,3 s (bài học 2.6).

Lượt manual 12/12 18:42 (image `0.1.0-b6f9f5f`, mô hình bỏ qua): `spark_analytics` **4 m 26 s** (11:49:48 → 11:54:14
UTC): `cache_jobs` 35,0 s · `cache_job_locations` 7,2 s · `salary_by_province` **60,8 s** (trước 565,2 s) · `pivot`
22,2 s · `skew` 3,1 s · `activity_join` 41,7 s · `statistics` 7,8 s · `upload_plans` 3,6 s · `write_mongo` 18,0 s.
Log có hai lỗi `KubernetesClientException` (timeout 10 s khi driver hỏi API server danh sách pod executor) – không
làm hỏng job; lần thứ hai xảy ra lúc dừng SparkSession. Tổng kết `spark_analytics`: 20 m 28 s → 17 m 50 s (mẫu mô
hình) → 11 m 25 s (mô hình mỗi 24 giờ) → 4 m 26 s (window trên 34 dòng đã tính).

### Cách chạy G10–G12 (thêm 14/12/2026)

| # | Terminal | Lệnh | Thành công khi |
|---|---|---|---|
| 1 | T1 | `bash scripts/demo-mode.sh streaming` | Airflow tạm dừng (job nặng không chạy song song) |
| 2 | T1 | `EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh bench_bucketing --repeat 3` | log `Kết quả` có hai dòng `shuffle`, `spj`; `Hai cấu hình cho cùng kết quả: True` (G10) |
| 3 | T1 | `bash scripts/bench-serving.sh` | bảng 6 dòng (2 câu hỏi × 3 đường đọc) (G11) |
| 4 | T1 | `bash deploy/kafka/install.sh && bash deploy/monitoring/install.sh` | pod `joblens-kafka-exporter-…` Running; promtool `SUCCESS: 9 rules found` |
| 5 | T1 | `bash deploy/data/replay-tinix.sh 3000 5` (gửi ~10 phút, **không** bật `bronze_jobs`); xem `/alerts` | `KafkaDataNotConsumed` PENDING rồi FIRING sau ~10 phút (G12). 3.000 tin này vào bronze ở bước 6 (bronze giữ mọi message, silver khử trùng theo id) |
| 6 | T1 | `bash deploy/spark/submit.sh bronze_jobs` | dashboard *JobLens – Streaming* có đường `bronze_jobs`; cảnh báo về INACTIVE |
| 7 | T1 | `bash scripts/demo-mode.sh streaming && bash deploy/airflow/install.sh` rồi `EXECUTORS=0 DRIVER_MEMORY=2g bash deploy/spark/submit.sh graph_provinces` (G13, thêm 16/12) | log `Tóm tắt: {...}` có `"failed": {}`, bảng `Tỉnh theo PageRank` 34 dòng |
| 8 | T1 | `NODE_DOWN=60 bash scripts/test-exactly-once.sh 3000 50 20 node` (G14; driver ở server thì dừng node Kafka; thoát mã 2 nếu cả hai ở server) | bảng cuối `ĐẠT`, có dòng "Node tắt / tới khi Ready lại" |
| 9 | T1 | `bash scripts/benchmark-batch-vs-streaming.sh 5000 50` rồi với cùng thư mục batch: `REUSE_A=<thư mục in ra> bash scripts/benchmark-batch-vs-streaming.sh 5000 200` và `… 5000 400` (G5: độ trễ theo tốc độ) | mỗi lượt một bảng p50/p95 độ trễ, thông lượng, độ đúng 0 |
| 10 | T1 → T2 → T3 | T1 `bash scripts/demo-job-alerts.sh subs` rồi `bash deploy/spark/submit.sh stream_job_alerts`; T2 (driver Running) `bash deploy/data/replay-tinix.sh 3000 50`; T3 (replay xong ~1 phút) `bash scripts/demo-job-alerts.sh check` (G15, thêm 16/12) | "sai hợp đồng job_match.v1: 0", ba đăng ký `demo-…` có cảnh báo, p95 độ trễ in ra |

Kết quả (14/12/2026):
- **G10:** lượt 1 lỗi sắp xếp `level_code` NULL; lượt 2 đo xong cả hai cấu hình nhưng `DROP TABLE … PURGE` lỗi
  NoSuchKey 404 (Spark tự xóa file mà Lakekeeper đã xóa) làm mất kết quả – sửa: in/lưu kết quả trước khi dọn, bỏ
  PURGE, lỗi dọn chỉ cảnh báo, tên bảng theo lượt chạy. Lượt 3 (18:18): Exchange theo `job_uid` 2 → **0**, shuffle ghi
  53,63 → 0,01 MB, thời gian 5,97 → 5,71 s (trong dao động), cùng kết quả – [`../benchmarks/bucketing.md`](../benchmarks/bucketing.md). ✅
- **G11:** MongoDB trực tiếp p50 2,6 ms (cửa sổ) / 4,6 ms (lương); Trino → MongoDB 200 / 179 ms; Trino tính lại từ
  silver 4.726 / 5.645 ms – [`../benchmarks/serving_stores.md`](../benchmarks/serving_stores.md). ✅
- **G12:** replay 3.000 tin ở 5 tin/s khi không có job đọc → `KafkaDataNotConsumed` FIRING (lúc chụp: active
  12 phút 42 giây, giá trị 3,78 tin/s – tốc độ trung bình 10 phút), về INACTIVE khi bật `bronze_jobs`; Prometheus đọc được
  `metrics_joblens_driver_spark_streaming_bronze_jobs_latency_Value` = 331 ms từ pod driver. Dashboard
  *JobLens – Streaming* chụp 16/12 ~14:29 (15 phút, replay 3.000 tin ở 50 tin/s): Kafka `jobs.raw.tinix.v1` đỉnh ~32 tin/s
  (rate 2 phút làm mượt 50 tin/s); Spark vào ~45 dòng/s, xử lý đỉnh ~135 dòng/s (= dòng / thời gian xử lý batch, nên lớn
  hơn tốc độ vào khi batch nhanh hơn chu kỳ); độ trễ micro-batch đỉnh ~10 s ở batch đầu (đọc phần tồn trong Kafka), còn
  lại < 1 s; state = 0 (`bronze_jobs` không giữ state). Ảnh đầu tiên có 7–14 đường cho cùng một query (mỗi lần chạy lại
  driver là một chuỗi) → gộp `max by (query)` (commit 2d8318b). ✅
- **G15:** đạt mọi tiêu chí; trễ p95 85 s < 5 phút. Trễ cao hơn `bronze_jobs` (p95 ~20 s ở cùng tốc độ, G5) – giả
  thuyết chưa kiểm: mỗi micro-batch chạy ba UDF Python (chuẩn hóa, gấp chữ cả mô tả) và đọc lại topic đăng ký, nên
  batch lâu hơn chu kỳ 10 s và tin xếp hàng; xem dòng `batch N: …` và metric `latency` của query `job_alerts` để xác
  nhận (`<cần đo>`). Ví dụ "Chuyên viên Tài chính" khớp `kế toán` nhờ mô tả – đúng luật (từ khóa tìm cả mô tả).

## 4. Rủi ro đã biết

- RAM máy dev: parquet Tinix có cột văn bản dài; bước 3 và 6 có thể cần `DRIVER_MEMORY=3g` và profile `full`. Hết RAM
  thì giảm bằng `--years 2025` (một năm ~109 nghìn tin) rồi chạy tiếp năm khác – MERGE không sinh trùng.
- `is_active`: tin đường lô (01/01 của năm) luôn hết hạn; chỉ tin replay trong 7 ngày còn mở.
