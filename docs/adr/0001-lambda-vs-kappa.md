# ADR 0001 – Lambda hay Kappa cho đường nạp dữ liệu tin tuyển dụng

- **Trạng thái:** Đã chấp nhận (2026-12-16) – cả 3 điều kiện đạt qua lần đo 2 (2026-11-04) và 3 (2026-12-16); người kiểm tra: `<người kiểm tra>`
- **Ngày:** 2026-10-22
- **Người viết:** `<tên>` · **Người kiểm tra:** `<người kiểm tra>`
- **Liên quan:** `joblens/docs/project-plan/03` (mục "Batch vs streaming", "Metrics nền tảng"),
  `joblens/docs/adr/0001-ranh-gioi-xu-ly-giua-cac-repo.md`

## Bối cảnh

Tin tuyển dụng đến từ crawler (theo đợt, vài nghìn tin/ngày mỗi nguồn) và từ bộ dữ liệu lịch sử VietJobs
(48.092 tin, nạp một lần). Người dùng cổng JobLens cần tin mới xuất hiện trong tìm kiếm và cảnh báo việc làm
(`alerts.job_match.v1`) nhanh; báo cáo lương theo tỉnh/cấp bậc (gold) chỉ cần cập nhật theo giờ.

Hai kiến trúc kinh điển:

- **Lambda:** hai đường song song – batch (đầy đủ, tính lại toàn bộ) và speed layer (streaming, xấp xỉ, gần
  thời gian thực); tầng phục vụ ghép kết quả hai đường. Mỗi phép biến đổi phải viết và giữ đúng ở hai nơi.
- **Kappa:** một đường duy nhất là luồng sự kiện có thể phát lại (Kafka); muốn tính lại thì phát lại luồng
  (replay) qua cùng một mã xử lý.

## Hiện trạng đã dựng

- Bronze `bronze.jobs_raw` (Iceberg, append-only) nhận dữ liệu từ **cả hai đường**: streaming `bronze_jobs`
  (Kafka → Spark Structured Streaming) và batch `vietjobs.py --sink bronze` (nạp lịch sử). Cùng một hàm
  `to_bronze` dùng cho cả hai nên không phải viết hai lần logic.
- Silver/gold chạy **batch theo lịch** (DAG `joblens_pipeline`, mỗi giờ): `MERGE INTO` theo `job_uid` nên kết quả
  không phụ thuộc dòng đến từ đường nào hay đến mấy lần (idempotent).
- Tái xử lý: Kafka giữ 7 ngày (`jobs.raw.*.v1`) để replay; Iceberg giữ snapshot để time travel; job silver có
  `--full` để tính lại từ toàn bộ bronze.

## Phương án

| | A. Lambda | B. Kappa thuần | C. Kappa cho nạp + batch theo lịch cho biến đổi (hiện trạng) |
|---|---|---|---|
| Đường nạp bronze | batch + streaming song song, ghép ở serving | chỉ streaming; lịch sử nạp bằng replay vào Kafka | streaming là đường chính; batch chỉ để nạp lịch sử/khôi phục, ghi cùng một bảng |
| Silver/gold | hai bản (batch + speed) | streaming liên tục | batch mỗi giờ, MERGE idempotent |
| Độ tươi bronze (p95) | batch: ≤ chu kỳ + 24–29 s (lần 2; lần 1: 122 s) | 18,4 s (trigger 10 s) / 61,4 s (trigger 1 phút) – lần 2 | như B |
| Độ tươi gold | speed layer: giây–phút | giây–phút | ≤ chu kỳ DAG (60 phút) + thời gian chạy (19 m 17 s – 30 m 47 s, hai lượt `joblens_pipeline` 12/12, [`../thi-nghiem-tinix.md`](../thi-nghiem-tinix.md)) |
| Chi phí thường trực | cao nhất (hai hệ) | job streaming chạy liên tục cho mọi tầng | một job streaming nhỏ (~1,5–1,6 GB khi không tải, lần 2) + job batch theo giờ |
| Số file nhỏ | nhiều | nhiều nhất | 5 file / 5.000 tin (trigger 10 s) hoặc 2 file (trigger 1 phút) – lần 2; `iceberg_maintenance` gộp 13 → 8 file |
| Độ phức tạp vận hành | cao: hai mã, ghép kết quả | trung bình: mọi biến đổi là streaming, khó với MERGE/GX/dbt | thấp–trung bình: một mã nạp, dbt/GX chạy batch quen thuộc |
| Tái xử lý | chạy lại batch | replay Kafka (giới hạn bởi retention) | replay Kafka hoặc `--full` trên bronze + time travel |

## Quyết định

Chọn **C – Kappa cho đường nạp, batch theo lịch cho silver/gold**, với điều kiện số đo trong
`benchmarks/batch_vs_streaming.md` cho thấy:

1. đường B đạt chỉ tiêu độ tươi bronze ≤ 2 phút (docs/project-plan/03) ở tải chuẩn – lần 1: p95 = 60,6 s; lần 2: 18,4 s
   (trigger 10 s), 61,4 s (trigger 1 phút), ở 100 tin/giây; lần 3: 22,2 / 21,2 / 19,3 s ở 50 / 200 / 400 tin/giây –
   không tăng theo tốc độ ✔;
2. hai đường cho cùng tập khóa (`độ đúng` = 0) – lần 1, cả hai lượt lần 2 và cả ba lượt lần 3: 0 ✔;
3. số file nhỏ của B được `iceberg_maintenance` gộp lại trong một chu kỳ DAG – 13 → 8 file, kích thước TB 2.609 → 4.226 KB, số dòng 76.199 không đổi (2026-11-04, toàn bảng bronze sau lượt streaming trigger 10 s) ✔. Không gộp được về ít hơn vì
   `rewrite_data_files` chỉ gộp file **trong cùng phân vùng** `days(ingest_ts), source` (cần ≥ 2 file mỗi phân vùng).

Lý do (số đo ở trên đã xác nhận): một mã nạp duy nhất cho cả dữ liệu sống và dữ liệu lịch sử (tinh thần
Kappa); silver/gold cần `MERGE INTO`, kiểm thử dbt và cổng GX – dễ làm đúng và kiểm tra ở chế độ batch; báo cáo
lương không cần độ tươi dưới một giờ. Nhu cầu gần thời gian thực (cảnh báo việc làm) sẽ đọc trực tiếp từ luồng
Kafka bằng job streaming riêng (ADR 0001 D4 của repo `joblens`), không cần speed layer cho gold.

## Hệ quả

- Phải giữ job streaming `bronze_jobs` chạy liên tục (chi phí thường trực) và theo dõi lag Kafka.
- Đường batch vẫn tồn tại nhưng chỉ cho nạp lịch sử – phải ghi đúng `kafka_topic = 'backfill.<nguồn>'` để phân biệt.
- Retention Kafka (7 ngày) giới hạn khả năng replay; tái xử lý xa hơn dùng `--full` trên bronze.
- Nếu sau này cần gold gần thời gian thực, xem lại phương án B cho riêng mart đó.

## Cần làm trước khi chuyển trạng thái "Đã chấp nhận"

- [x] Lần 1: trigger 10 giây, 100 tin/giây (`benchmarks/batch_vs_streaming.md`).
- [x] Lần đo đầy đủ có chi phí của đường A; lần với trigger 1 phút; đo số file trước/sau `iceberg_maintenance` (lần 2).
- [x] Theo kịp ở tốc độ cao hơn: 50 / 200 / 400 tin/giây (lần 3, 2026-12-16).
- [x] Điền các ô `<…>` ở trên bằng số đo, dẫn link tới lần đo.
- [x] Thêm ADR vào danh mục `joblens/adr-index.md` (repo chung) – PR 2026-12-16.

## Giới hạn của số đo

- N = 5.000 tin mỗi lượt nên thông lượng của B bị chu kỳ trigger chi phối; trần xử lý của `bronze_jobs` chưa đo.
- Đo trên một máy (k3d 3 node, WSL 11 GiB), Kafka 1 broker: chưa có số đo khi broker hỏng hay nhiều partition.
