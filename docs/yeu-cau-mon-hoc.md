# Yêu cầu bài tập lớn IT4931 và đối chiếu với nền tảng JobLens

Nguồn: trang môn học của giảng viên – <https://datalab.vn/teaching/it4043e-big-data-storage-and-processing> (bản tiếng
Anh IT4043E; bản tiếng Việt <https://datalab.vn/teaching/it4931-luu-tru-va-xu-ly-du-lieu-lon> cùng nội dung), mục
"Hướng dẫn bài tập lớn" (*milestone project*). Đọc lại ngày **2026-11-03**: nội dung không đổi so với lần đọc
2026-10-23. Trang **không** ghi thang điểm, hạn nộp, yêu cầu buổi demo hay thông báo mới – hỏi lại giảng viên.

Dùng tài liệu này để: (1) biết chính xác giảng viên yêu cầu gì, (2) biết mỗi yêu cầu được chứng minh ở file nào và
bước demo nào, (3) biết việc còn lại (mục 7). Kế hoạch mở rộng theo góp ý của giảng viên tháng 11 (biến đổi dữ liệu,
sáng tạo, production): [`ke-hoach-mo-rong.md`](ke-hoach-mo-rong.md). Phần phối hợp với repo Web Mining: [`phoi-hop-web-mining.md`](phoi-hop-web-mining.md).

Trạng thái (cập nhật 2026-11-10): ✅ có và đã chạy trên cụm · 🧪 có mã + kiểm thử, chưa chạy đủ trên cụm hoặc chưa đo ·
⬜ chưa có

---

## 1. Yêu cầu trên trang môn học (tóm tắt sát nguyên văn)

**Mục tiêu**
- Xây dựng một hệ thống xử lý dữ liệu lớn **hoàn chỉnh**, giải quyết một **bài toán thực tế**.
- Áp dụng kiến trúc **Lambda hoặc Kappa**.
- Pipeline đầu-cuối: **thu thập → xử lý → lưu trữ → trực quan hóa**.

**Công nghệ bắt buộc**

| Thành phần | Yêu cầu | Ghi chú của giảng viên |
|---|---|---|
| Xử lý | Apache Spark (PySpark hoặc Scala) | Dùng framework khác thì phải giải thích kiến trúc và so sánh ưu/nhược với Spark |
| Lưu trữ phân tán | HDFS hoặc tương đương | |
| Hàng đợi thông điệp | Apache Kafka, RabbitMQ hoặc tương tự | |
| Cơ sở dữ liệu | NoSQL | |
| Triển khai | Kubernetes hoặc Cloud | "Chỉ dùng Docker thì không được khuyến khích" |

**Kỹ năng Spark (mức trung cấp, qua nhiều loại transformation và action)**
1. Tổng hợp phức tạp: window function, hàm tổng hợp nâng cao, pivot/unpivot, hàm tổng hợp tùy biến.
2. Biến đổi nâng cao: biến đổi nhiều giai đoạn, chuỗi thao tác, UDF cho logic nghiệp vụ.
3. Join: broadcast join cho dữ liệu lệch, sort-merge join cho dữ liệu lớn, tối ưu nhiều join.
4. Tối ưu hiệu năng: partition pruning, bucketing, cache/persist, tối ưu truy vấn và kế hoạch thực thi.
5. Streaming: Structured Streaming với nhiều output mode, watermark và dữ liệu trễ, quản lý state, exactly-once.
6. Phân tích nâng cao: Spark MLlib, GraphFrames, tính toán thống kê, phân tích chuỗi thời gian.

**Báo cáo – 4 phần**
1. **Định nghĩa bài toán:** bài toán đã chọn, **vì sao phù hợp với dữ liệu lớn**, **phạm vi và giới hạn**.
2. **Kiến trúc và thiết kế:** thiết kế tổng thể Lambda/Kappa, thành phần và vai trò, sơ đồ luồng dữ liệu và tương tác.
3. **Chi tiết triển khai:** mã nguồn có tài liệu, cấu hình theo môi trường, triển khai và giám sát.
4. **Bài học kinh nghiệm:** mỗi bài học theo 4 phần – *Mô tả vấn đề*, *Các cách đã thử*, *Giải pháp cuối cùng*,
   *Điều rút ra* – trong 11 nhóm (mục 5).

**Lịch môn học (16 tuần, trang không ghi ngày cụ thể)**

| Tuần | Nội dung |
|---|---|
| 1–2 | Tổng quan; hệ sinh thái Hadoop |
| 3 | Kiến trúc dữ liệu lớn + giới thiệu bài tập lớn |
| 4 | HDFS |
| 5–7 | Lưu trữ NoSQL (3 buổi) |
| 8 | Hệ thống thông điệp phân tán |
| 9–10 | Spark (2 buổi) |
| 11 | Spark Structured Streaming |
| 12 | Phân tích dữ liệu lớn |
| **13–15** | **Thuyết trình bài tập lớn** |
| 16 | Tổng kết |

**Yêu cầu thêm của giảng viên sau checkpoint 26/10 (nói trực tiếp, không có trên trang):** thực hiện thêm biến đổi dữ
liệu, **thêm nhiễu vào dữ liệu rồi xử lý nhiễu** – kế hoạch ở mục 6.

---

## 2. Đối chiếu: yêu cầu chung và công nghệ

| Yêu cầu | Trạng thái | Ở đâu | Demo ([`chay-demo.md`](chay-demo.md)) |
|---|---|---|---|
| Hệ thống hoàn chỉnh, bài toán thực tế | ✅ | Tin tuyển dụng VN: từ 07/12/2026 dữ liệu chính là Tinix (~607 nghìn tin mọi ngành, 2022–2026 – [`adr/0002-tinix-du-lieu-chinh.md`](adr/0002-tinix-du-lieu-chinh.md)); trước đó VietJobs 48.092 tin → lương / cấp bậc / tỉnh / kỹ năng / đãi ngộ – [`kien-truc.md`](kien-truc.md) mục 1 | phần 1 |
| Kiến trúc Lambda **hoặc** Kappa | ✅ dựng xong · ✅ đủ số đo, ADR chờ nhóm duyệt | Kappa cho đường nạp + batch theo lịch cho silver/gold – [`adr/0001-lambda-vs-kappa.md`](adr/0001-lambda-vs-kappa.md), [`../benchmarks/batch_vs_streaming.md`](../benchmarks/batch_vs_streaming.md) | phần 1, 4 |
| Pipeline thu thập → xử lý → lưu trữ → trực quan hóa | ✅ | Kafka → Spark → Iceberg/MongoDB → Trino → Grafana | toàn bộ |
| Spark | ✅ | `spark-jobs/` (Spark 4.1.3, PySpark) | phần 2–6 |
| Lưu trữ phân tán (HDFS hoặc tương đương) | ✅ | SeaweedFS (S3 API) + Apache Iceberg – `deploy/storage/`. Lý do không dùng HDFS: [`kien-truc.md`](kien-truc.md), hỏi đáp ở [`chay-demo.md`](chay-demo.md) mục 7 | phần 2 |
| Hàng đợi thông điệp | ✅ | Strimzi Kafka 4.3.1 KRaft, topic khai báo bằng `KafkaTopic` – `deploy/kafka/` | phần 4 |
| NoSQL | ✅ | MongoDB 8.0 – `deploy/mongodb/`: `province_windows` (streaming), `analytics_*` (Spark). Lý do đo được (14/12): đọc kết quả tính sẵn trong MongoDB p50 2,6–4,6 ms, qua Trino 0,2 s, tính lại từ silver 4,7–5,6 s ([`../benchmarks/serving_stores.md`](../benchmarks/serving_stores.md)) | phần 4, 6 |
| Kubernetes hoặc Cloud | ✅ k3d · ✅ Codespaces | k3d trên máy (`deploy/`); GitHub Codespaces – [`cloud-codespaces.md`](cloud-codespaces.md) (issue #1 đã xử lý, nhóm xác nhận 16/12) | phần 1 |

## 3. Đối chiếu: kỹ năng Spark

| Nhóm | Kỹ thuật | Trạng thái | Ở đâu |
|---|---|---|---|
| 1. Tổng hợp phức tạp | Window function | ✅ | `silver_job_postings.py` (bản crawl mới nhất mỗi `job_uid`); `analytics_spark.py` (dense_rank trong vùng, tỉ trọng cộng dồn, trung bình trượt 3 giờ) |
| | Pivot / unpivot | ✅ | `analytics_spark.level_region_pivot` (vùng × cấp bậc, unpivot đối chiếu tổng) |
| | Hàm tổng hợp tùy biến | ✅ | `analytics_spark.trimmed_mean` (pandas UDF tổng hợp) |
| 2. Biến đổi nâng cao | Nhiều giai đoạn, chuỗi thao tác | ✅ | Kafka → parse → chuẩn hóa → MERGE (`bronze_jobs.py`, `silver_job_postings.py`) |
| | UDF cho logic nghiệp vụ | ✅ | `normalize_udf` (lương, 34 tỉnh, kinh nghiệm, cấp bậc) |
| | *Biến đổi + xử lý nhiễu (yêu cầu thêm)* | ✅ | `normalize.clean_text`, lương năm, tỉnh gõ sai, ngoại lai; `bronze.ingest_errors` – [`thi-nghiem-nhieu.md`](thi-nghiem-nhieu.md) |
| 3. Join | Broadcast join (dữ liệu lệch) | ✅ | `analytics_spark.explode_locations` – tin ⋈ 34 tỉnh; Hà Nội/TP.HCM chiếm phần lớn |
| | Sort-merge join | ✅ | `analytics_spark.activity_join` – silver ⋈ snapshot theo `job_uid` (hint MERGE) |
| | Tối ưu nhiều join | ✅ | `bench_joins.py`: sort-merge 2,61 s → broadcast 2,44 s → AQE 2,01 s → AQE + viết lại thứ tự join 1,78 s, cùng kết quả ([`../benchmarks/join_optimization.md`](../benchmarks/join_optimization.md)) |
| 4. Hiệu năng | Partition pruning | ✅ | bronze `days(ingest_ts), source`; cờ `bronze_filter_pushed` trong `plan_checks` |
| | Bucketing | ✅ | silver `bucket(16, job_uid)`; `bench_bucketing.py` (14/12): join theo bucket của Iceberg (storage-partitioned join) bỏ 2 → 0 shuffle theo `job_uid`, shuffle ghi 53,63 → 0,01 MB, cùng kết quả ([`../benchmarks/bucketing.md`](../benchmarks/bucketing.md)) |
| | Cache / persist | ✅ | `bronze_jobs.py` (persist mỗi micro-batch); `analytics_spark.py` |
| | Kế hoạch thực thi | ✅ | `analytics_spark.plan_text` → `s3://joblens/reports/spark-plans/`; cột `plan_checks` trên Grafana |
| 5. Streaming | Structured Streaming | ✅ | `bronze_jobs.py`, `stream_province_windows.py` |
| | Nhiều output mode | ✅ | `stream_province_windows.py --output-mode update\|append` – cả hai đã chạy trên cụm; `append` ghi mỗi cửa sổ đúng một lần khi đóng ([`thi-nghiem-spark.md`](thi-nghiem-spark.md) mục B) |
| | Watermark, dữ liệu trễ | ✅ | watermark 10 phút, replay `--late-every 10`: lượt 24/10 có batch bỏ 8, 4, 7 dòng (`deploy/compat.md`); lượt tập dượt 25/10 bỏ 10 dòng (chưa ghi `compat.md`) |
| | Quản lý state | ✅ | aggregation theo cửa sổ; `numRowsTotal` 30–57 dòng |
| | Exactly-once | ✅ | checkpoint offset Kafka + mỗi micro-batch ghi Iceberg một lần theo khóa `<query id>:<batch id>` (`bronze_jobs.append_once`, từ 08/12 – trước đó chỉ at-least-once, bài học 3.4); upsert idempotent theo `_id` (MongoDB); thử sập `scripts/test-exactly-once.sh` 11/12: kill và crash đều 3.000/3.000, 0 trùng, crash có 1 batch bỏ qua ([`thi-nghiem-tinix.md`](thi-nghiem-tinix.md) G8); 16/12 tắt node chạy Kafka 66 s giữa lúc replay: 3.000/3.000, 0 trùng, driver tự chạy tiếp (G14) |
| 6. Phân tích nâng cao | Spark MLlib | ✅ | `analytics_spark.salary_model` – Pipeline + CrossValidator; RMSE 10,32 so với 11,20 của mô hình đoán trung vị ([`../benchmarks/spark_analytics.md`](../benchmarks/spark_analytics.md)) |
| | Thống kê | ✅ | tương quan kinh nghiệm–lương, phân vị |
| | Chuỗi thời gian | ✅ | lượng nạp theo giờ, trung bình trượt (`ingest_hourly`) |
| | GraphFrames | ✅ | `graph_provinces.py` (16/12): đồ thị tuyển dụng chung giữa 34 tỉnh (cạnh = số công ty tuyển ở cả hai tỉnh) – degrees, PageRank, connected components, label propagation, triangle count, motif tìm cặp tỉnh khác vùng nối mạnh; GraphFrames 0.11.0 trong image. Dữ liệu của BD, không phải đồ thị kỹ năng của WM6 ([`phoi-hop-web-mining.md`](phoi-hop-web-mining.md) mục 6). Đã chạy 16/12: đủ 6 thuật toán, 55 giây; ngưỡng 20 công ty chung cho đồ thị mật độ 0,73, 1 cụm – kết quả ở [`../benchmarks/graph_provinces.md`](../benchmarks/graph_provinces.md) |

## 4. Đối chiếu: báo cáo

| Phần | Giảng viên yêu cầu | Trạng thái | Nguồn trong repo |
|---|---|---|---|
| 1. Định nghĩa bài toán | bài toán; vì sao hợp dữ liệu lớn; phạm vi, giới hạn | 🧪 bản nháp [`report/01-dinh-nghia-bai-toan.md`](report/01-dinh-nghia-bai-toan.md) | [`kien-truc.md`](kien-truc.md) mục 1, 4; EDA VietJobs (`joblens/docs/project-plan/13`) |
| 2. Kiến trúc và thiết kế | Lambda/Kappa; thành phần, vai trò; sơ đồ luồng, tương tác | 🧪 bản nháp [`report/02-kien-truc-thiet-ke.md`](report/02-kien-truc-thiet-ke.md) | [`kien-truc.md`](kien-truc.md) (2 sơ đồ), [`adr/0001-lambda-vs-kappa.md`](adr/0001-lambda-vs-kappa.md) |
| 3. Chi tiết triển khai | mã có tài liệu; cấu hình theo môi trường; triển khai, giám sát | ⬜ chưa viết thành văn (tư liệu đủ) | `README.md`, `deploy/README.md` (profile full/lite, Codespaces), `deploy/compat.md`, Grafana, `benchmarks/` |
| 4. Bài học kinh nghiệm | 4 phần × 11 nhóm | 🧪 bản nháp | [`report/bai-hoc-kinh-nghiem.md`](report/bai-hoc-kinh-nghiem.md) – còn 2 chỗ `<cần đo>` |

Gợi ý cho phần 1 ("vì sao hợp dữ liệu lớn"): **khối lượng** (nhiều trang tuyển dụng, tin được crawl lại nhiều lần →
bronze lớn hơn silver), **tốc độ** (tin mới liên tục, cần độ tươi ≤ 2 phút ở bronze), **đa dạng** (lương, địa điểm,
kinh nghiệm ghi tự do, mỗi nguồn một kiểu). Giới hạn: 48.092 tin VietJobs trên cụm một máy; crawler chưa ghép (mục 4
của [`phoi-hop-web-mining.md`](phoi-hop-web-mining.md)).

## 5. Bài học kinh nghiệm – 11 nhóm của giảng viên

| # | Nhóm (theo trang môn học) | Có trong bản nháp | Bổ sung nên viết (sự cố thật 24/10–03/11) |
|---|---|---|---|
| 1 | Thu thập dữ liệu: nhiều nguồn, chất lượng, dữ liệu trễ, trùng lặp và phiên bản | 1.1–1.4 | Thí nghiệm nhiễu (mục 6) |
| 2 | Xử lý Spark: tối ưu job, bộ nhớ, tinh chỉnh partition, tối ưu theo chi phí (CBO) | 2.1–2.3 | Đo AQE / thứ tự join |
| 3 | Xử lý luồng: exactly-once, cửa sổ, state, phục hồi | 3.1–3.3 | Log tiến độ bỏ sót batch (đã sửa in mọi batch) |
| 4 | Lưu trữ: định dạng, phân vùng, nén, dữ liệu nóng/lạnh | 4.1–4.2 | Số file trước/sau compaction: 13 → 8, số dòng không đổi (04/11) |
| 5 | Tích hợp hệ thống: khám phá dịch vụ, xử lý lỗi, circuit breaker, cân bằng tải | 5.1–5.3 | SQLPad nghe sai cổng do biến môi trường của Service Kubernetes; Trino lưu lược đồ MongoDB đoán từ collection rỗng |
| 6 | Tối ưu hiệu năng: cache, tối ưu truy vấn, cấp phát tài nguyên, nút thắt | 6.0–6.2 | |
| 7 | Giám sát và gỡ lỗi: metrics, cảnh báo, gom log, tìm nguyên nhân gốc | 7.1–7.2; lỗi OOMKilled ở `van-hanh-tinix.md` mục 2 | Giám sát luồng: Kafka Exporter + số đo Spark Structured Streaming, 3 cảnh báo – `KafkaDataNotConsumed` đã FIRING rồi INACTIVE trên cụm 14/12 (✅, G12); dashboard *JobLens – Streaming*; Prometheus + 6 quy tắc cảnh báo (`deploy/monitoring/prometheus-values.yaml`); 11/12 thấy `ComputePodFailed` FIRING (19) trên cụm rồi về INACTIVE sau khi dọn pod lỗi (`van-hanh-tinix.md` 3b) ✅ |
| 8 | Mở rộng: ngang/dọc, tự động, dự trù tài nguyên, chi phí | 8.1 | |
| 9 | Chất lượng dữ liệu và kiểm thử: kiểm tra hợp lệ, unit, tích hợp, hiệu năng | 9.1–9.2 | Thí nghiệm nhiễu: đo precision/recall (mục 6) |
| 10 | Bảo mật và quản trị: phân quyền, mã hóa, nhật ký kiểm toán, tuân thủ | 10.1–10.2 | Công cụ sửa dữ liệu dùng user ứng dụng, mật khẩu trong Secret |
| 11 | Chịu lỗi: phục hồi, nhân bản, sao lưu, khôi phục thảm họa | 11.1–11.3 | `demo-mode.sh` bỏ qua pause khi scheduler chưa sẵn sàng; Codespaces vỡ do khóa GPG kho Yarn |

## 6. Yêu cầu thêm: biến đổi dữ liệu + nhiễu (đã làm – [`thi-nghiem-nhieu.md`](thi-nghiem-nhieu.md), số liệu [`../benchmarks/noise_robustness.md`](../benchmarks/noise_robustness.md))

1. **Tiêm nhiễu có kiểm soát** trong công cụ replay (`vietjobs.py --noise <tỉ lệ> --seed <n>`): định dạng lương
   (`15-25tr`, dấu chấm phân cách, USD), đơn vị/thang đo (lương năm, mất "triệu", đảo min/max), chính tả địa điểm
   (không dấu, viết tắt, tên tỉnh cũ trước sáp nhập 2025), lỗi mã hóa (mojibake, NFD/NFC), giá trị thiếu/giữ chỗ,
   ngoại lai, bản trùng/đến sai thứ tự, message hỏng. Ghi **tệp đáp án** (tin nào bị nhiễu gì, giá trị sạch là gì).
2. **Xử lý nhiễu ở silver:** làm sạch văn bản, phân tích lương bền hơn, so khớp địa điểm bỏ dấu + khoảng cách chỉnh sửa
   trên danh sách alias, phát hiện ngoại lai (khoảng cứng + median ± k·MAD theo cấp bậc × vùng), **bảng cách ly kèm mã
   lý do** thay cho loại bỏ im lặng, thêm kỳ vọng GX về tỉ lệ cách ly/ngoại lai.
3. **Đo:** precision/recall theo loại nhiễu, tỉ lệ khôi phục đúng giá trị sạch, sai số trung vị lương ở gold khi nhiễu
   0/10/20/40% có và không làm sạch → `benchmarks/noise_robustness.md` + ô Grafana.
4. **Ràng buộc:** chạy trong namespace riêng `lab.*` để không làm bẩn bảng thật; cột/bảng mới (cờ ngoại lai, bảng cách
   ly) phải thêm contract ở `joblens` trước và báo nhóm; khử trùng gần giống giữa các trang **không** làm ở đây (của
   Web Mining, ADR 0001 D5) – chỉ xử lý bản trùng chính xác và bản đến sai thứ tự.

## 7. Việc còn lại (theo thứ tự ưu tiên)

| # | Việc | Phục vụ | Trạng thái |
|---|---|---|---|
| 1 | Thí nghiệm nhiễu (mục 6, [`thi-nghiem-nhieu.md`](thi-nghiem-nhieu.md)): tiêm nhiễu → xử lý → đo | Yêu cầu thêm; Spark nhóm 2; bài học nhóm 1, 9 | ✅ cả 3 phần đã chạy trên cụm (robust xử lý đúng ~98% tin nhiễu, baseline ~42%) |
| 2 | Thí nghiệm batch vs streaming lần 2 (không `REUSE_A`, thêm trigger 1 phút) | ADR Kappa | ✅ [`../benchmarks/batch_vs_streaming.md`](../benchmarks/batch_vs_streaming.md) Lần 2 |
| 2b | Batch vs streaming lần 3: tốc độ 50 / 200 / 400 tin/giây (16/12) | G5, ADR Kappa | ✅ trễ p95 19–22 s, không tăng theo tốc độ – [`../benchmarks/batch_vs_streaming.md`](../benchmarks/batch_vs_streaming.md) Lần 3 |
| 3 | Đo số file bronze trước/sau `iceberg_maintenance` | ADR Kappa (điều kiện 3), bài học 4.1 | ✅ 13 → 8 file, số dòng không đổi |
| 4 | Chạy `stream_province_windows --output-mode append`, ghi `deploy/compat.md` | Spark nhóm 5 | ✅ |
| 5 | Đo tối ưu nhiều join: AQE bật/tắt, thứ tự join, so kế hoạch + thời gian | Spark nhóm 3 | ✅ [`../benchmarks/join_optimization.md`](../benchmarks/join_optimization.md) (−32%) |
| 6 | GraphFrames trên dữ liệu của BD (mục 6 của [`phoi-hop-web-mining.md`](phoi-hop-web-mining.md)) – làm luôn, không chờ trả lời (16/12) | Spark nhóm 6 | ✅ 16/12 |
| 7 | Chuyển ADR 0001 (Lambda/Kappa) sang "Đã chấp nhận" sau việc 2, 3 | Báo cáo phần 2 | ✅ 16/12 (kèm lần đo 3; chờ người kiểm tra ký) |
| 8 | Điền 5 chỗ `<cần đo>` + viết các bài học bổ sung ở mục 5 | Báo cáo phần 4 | 🧪 16/12: điền 4 chỗ, thêm bài học 8.2–8.4, 10.3–10.4, 11.6; còn 2 chỗ (số lần Trino khởi động lại, RAM profile lite) |
| 9 | Viết báo cáo phần 1–3 thành văn (không chép nguyên văn giữa các báo cáo môn – R3; không dùng chung hình – R5) | Báo cáo | ⬜ |
| 10 | Ghép với Web Mining theo [`phoi-hop-web-mining.md`](phoi-hop-web-mining.md) (crawler → Kafka, image mô hình, mart gold còn thiếu) | Hệ thống hoàn chỉnh | ✅ 29/11: dữ liệu crawl thật (888 tin, 144 review) + 3 image mô hình bản thật chạy trong DAG, 11 task xanh ([`thi-nghiem-du-lieu-that.md`](thi-nghiem-du-lieu-that.md) lần 2); WM kết thúc 16/12 – không ghép thêm |
| 11 | Slide + video dự phòng cho buổi thuyết trình (tuần 13–15) | Thuyết trình | ⬜ |
| 12 | Hỏi giảng viên: lịch thuyết trình của nhóm, hạn nộp báo cáo, thang điểm | – | ⬜ |
| 13 | README: điền thành viên, MSSV, vai trò, ngày giảng viên đồng ý | Bài nộp | ⬜ |
| 14 | **Biến đổi dữ liệu T1** – lịch sử tin SCD loại 2 (`silver.job_postings_history`, `MERGE INTO` / `dbt snapshot`) – [`ke-hoach-mo-rong.md`](ke-hoach-mo-rong.md) mục 2 | Góp ý giảng viên 2026-11 (biến đổi dữ liệu) | ✅ 51.223 phiên bản / 50.095 tin, 811 tin từng thay đổi ([`bien-doi-du-lieu.md`](bien-doi-du-lieu.md)) |
| 15 | **T2** – gold tăng dần (dbt `incremental`) + mart mới, đo dựng lại toàn bộ vs tăng dần | Góp ý giảng viên; L04, L09 | ✅ full-refresh 5,6 s, tăng dần 2,8 s / 0 dòng ([`../benchmarks/incremental_gold.md`](../benchmarks/incremental_gold.md)); sau một lần sửa lương chỉ tính lại 62/451 và 3/12 dòng |
| 16 | **T6** – sort order / partition evolution trên silver, đo byte/file Trino quét | Góp ý giảng viên; L03 | ✅ bronze 11 → 6 file ứng viên, Trino 10,29 → 7,34 MB; history 2,90 MB → 191,85 kB ([`../benchmarks/layout_iceberg.md`](../benchmarks/layout_iceberg.md)) |
| 17 | T4 phiên + phễu trên `events.user.v1`; T3 replay Kappa vào nhánh Iceberg (sau khi kiểm tra retention); T5 tỷ giá theo ngày | Góp ý giảng viên; L08, L09 | ⬜ |
| 18 | Production: Kafka 3 broker + demo hỏng broker (P1), job cảnh báo việc làm (P2), MongoDB replica set (P3), SLO p99,9 (P4), Prometheus + cảnh báo, GitHub Actions | Góp ý giảng viên (production); L06, L08 | Prometheus + cảnh báo 🧪 (chưa có Alertmanager/kênh gửi); GitHub Actions ✅ (`.github/workflows/ci.yml`); job cảnh báo việc làm (P2) ✅ 16/12: 565 cảnh báo đúng hợp đồng, trễ p95 85 s (G15); còn lại ⬜ |
| 19 | **Thí nghiệm F – dữ liệu crawl thật** qua Kafka → bronze → silver → lịch sử → mô hình WM → gold, đối soát từng tầng ([`thi-nghiem-du-lieu-that.md`](thi-nghiem-du-lieu-that.md)) | Hệ thống hoàn chỉnh; dữ liệu thật | ✅ 28–29/11: F1, F2, F3, F5, F7 đạt; F4 không có tin đổi thật; F6 chỉ đối chiếu được ABSA (kỹ năng, đãi ngộ không có số WM để so) |
