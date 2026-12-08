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
| G5 | **Đường luồng:** replay tin 2026 ở 50/200/500 tin/giây – độ trễ tới bronze, lag của consumer | `replay-tinix.sh`, Grafana (Kafka lag), `benchmark-batch-vs-streaming.sh` | trễ p95 < 60 s ở 200 tin/giây (`<cần đo>`) |
| G6 | **Bố cục Iceberg ở cỡ lớn:** đọc gold theo năm khi silver có/không sắp xếp, có/không `bucket(16, job_uid)` | `bench-layout.sh` trên bảng Tinix | số file đọc giảm, thời gian truy vấn ghi lại |
| G8 | **Chịu lỗi streaming:** giết driver `bronze_jobs` giữa lúc replay (kill), và tự sập đúng sau commit Iceberg trước checkpoint (crash) | `scripts/test-exactly-once.sh … kill` / `… crash` | bronze ghi thêm = số message replay, 0 dòng trùng; kịch bản crash có ≥ 1 batch "bỏ qua" |
| G9 | **Phục hồi bảng bằng snapshot:** xóa nhầm nửa bảng gold rồi rollback | `scripts/demo-time-travel.sh` | số dòng sau rollback = trước lỗi |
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

`<cần đo>` – điền sau khi chạy; thêm một dòng `deploy/compat.md` (commit BD, `WM_LIB_REF`, số tin).

| # | Kết quả | Đạt? |
|---|---|---|
| G1 | `<cần đo>` | |
| G2 | `<cần đo>` | |
| G3 | `<cần đo>` | |
| G4 | `<cần đo>` | |
| G5 | `<cần đo>` | |
| G6 | `<cần đo>` | |
| G7 | `<cần đo>` | |
| G8 | `<cần đo>` | |
| G9 | `<cần đo>` | |

## 4. Rủi ro đã biết

- RAM máy dev: parquet Tinix có cột văn bản dài; bước 3 và 6 có thể cần `DRIVER_MEMORY=3g` và profile `full`. Hết RAM
  thì giảm bằng `--years 2025` (một năm ~109 nghìn tin) rồi chạy tiếp năm khác – MERGE không sinh trùng.
- `is_active`: tin đường lô (01/01 của năm) luôn hết hạn; chỉ tin replay trong 7 ngày còn mở.
