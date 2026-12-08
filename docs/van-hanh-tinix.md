# Vận hành: nạp toàn bộ Tinix trên cụm dev (08–09/12/2026)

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

Bài học cho báo cáo (viết đầy đủ sau):
- Giới hạn thật là bộ nhớ ngoài heap Java (Python, Arrow, giải nén), không phải heap – tăng `memoryOverhead`, giảm heap.
- Merge-on-read rẻ khi ghi nhưng đắt khi đọc: một UPDATE toàn bảng sinh hàng trăm nghìn dòng xóa – cần compaction.
- Cổng chất lượng (GX) bắt được lỗi chuẩn hóa địa chỉ, không phải thiếu dữ liệu – sửa code, không hạ ngưỡng.
- Kafka tách nơi gửi và nơi đọc: replay chạy khi job streaming chưa bật, dữ liệu chờ trong topic rồi được đọc sau.

## 3. Chạy tiếp (theo thứ tự)

Mọi lệnh ở gốc repo trong WSL. Mỗi lệnh xong mới chạy lệnh sau.

```bash
# 3.1 Nạp patch, triển khai lại Airflow (build lại image Spark + dbt, nạp DAG mới)
git pull
git am /mnt/c/Users/Admin/Downloads/joblens-gold-fix.patch && git push
bash deploy/airflow/install.sh

# 3.2 Kiểm tra DAG đã tuần tự: Airflow → joblens_pipeline → Graph phải là một đường thẳng
#     silver_job_postings → … → enrich_jobs → dbt_build_gold → spark_analytics → iceberg_maintenance

# 3.3 Chạy lại phần gold: Airflow → run hỏng gần nhất → ô dbt_build_gold → Clear Task Instance
#     → bật Downstream, tắt Upstream/Past/Future → Confirm. Đạt khi 7 ô xanh, log dbt kết thúc "ERROR=0".
#     (Hoặc bấm Trigger, mining_full_refresh = false.)

# 3.4 Kiểm tra
bash scripts/trino.sh "SELECT p.source, count(DISTINCT p.job_uid) AS jobs, count(DISTINCT s.job_uid) AS with_skills FROM iceberg.silver.job_postings p LEFT JOIN iceberg.silver.job_skills s ON p.job_uid = s.job_uid GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT source, count(*) AS rows, count_if(is_active) AS active, round(100.0 * count_if(cardinality(location_codes) > 0) / count(*), 1) AS pct_location FROM iceberg.silver.job_postings GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT kafka_topic, count(*) AS rows, count(DISTINCT source_job_id) AS ids FROM iceberg.bronze.jobs_raw WHERE source = 'tinix' GROUP BY 1 ORDER BY 1"
bash scripts/trino.sh "SELECT year, category_source, skill_id, job_count, round(share * 100, 1) AS pct, yoy_significant FROM iceberg.gold.mart_skill_demand_yearly WHERE year = 2025 AND category_source = 'ALL' ORDER BY share DESC LIMIT 15"
```

Đạt khi: mọi nguồn trừ `synthetic` có `with_skills` > 0; `tinix` có ~46.727 tin `active`; bronze có hai dòng
(`backfill.tinix` 560.131 và `jobs.raw.tinix.v1` với `rows = ids`); truy vấn cuối trả 15 kỹ năng.

### Nếu hỏng

| Hiện tượng | Làm |
|---|---|
| Task Airflow đỏ | Ô đỏ → Logs → chép ~30 dòng cuối (không chép phần mô tả pod) |
| dbt "Connection refused" | `kubectl get pod -n serving` và `kubectl describe pod -n serving -l app.kubernetes.io/component=coordinator \| grep -A5 "Last State"` |
| Job Spark chạy tay `OOMKilled` | Thêm `EXECUTOR_OVERHEAD=2g` (Python nặng) hoặc `EXECUTOR_MEMORY=2g` (nếu log là `java.lang.OutOfMemoryError`) |
| Muốn dừng DAG giữa chừng | Run đang chạy → ✓/✗ → Mark as failed; rồi `bash scripts/demo-mode.sh streaming` |

Lệnh chạy tay từng job (Airflow tắt bằng `bash scripts/demo-mode.sh streaming`, bật lại bằng `... airflow`):

```bash
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh silver_job_postings --chunks 4
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh silver_job_history
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh gx_silver
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1g EXECUTOR_OVERHEAD=2g bash deploy/spark/submit.sh enrich_jobs
DRIVER_MEMORY=1g EXECUTOR_MEMORY=1536m EXECUTOR_OVERHEAD=1536m bash deploy/spark/submit.sh maintenance_iceberg
```

## 4. Còn lại sau khi gold xanh

1. Phase G: `bash scripts/test-exactly-once.sh 3000 50 20 kill`, `... crash`, `bash scripts/demo-time-travel.sh gold.mart_skill_demand_yearly`.
2. Điền số đo vào `docs/thi-nghiem-tinix.md` (G1–G9), thêm dòng `deploy/compat.md`, viết bài học mục 2 vào `docs/report/bai-hoc-kinh-nghiem.md`.
3. Sửa `AGENTS.md` ở repo `joblens` (`docs/project-plan/templates/agents/big-data.md`): repo này nay ghi `silver.job_skills`, `silver.job_benefits` (contract 0.2.0).
4. Prometheus + node-exporter + cảnh báo (chưa làm).
