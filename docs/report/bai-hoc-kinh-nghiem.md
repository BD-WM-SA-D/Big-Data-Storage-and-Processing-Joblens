# Bài học kinh nghiệm (nguồn cho mục 4 báo cáo IT4931)

Mẫu theo yêu cầu môn học: **Mô tả vấn đề → Các cách đã thử (kèm đánh đổi) → Giải pháp cuối cùng → Điều rút ra.**
Mỗi bài học là sự việc thật đã gặp khi dựng nền tảng (10/2026), kèm ngày và file liên quan để kiểm chứng. Số liệu
lấy từ log/đầu ra thật; chỗ chưa đo ghi `<cần đo>`. Khi chuyển vào báo cáo, viết lại thành văn (quy tắc R3: không chép
nguyên văn giữa các báo cáo).

---

## 1. Thu thập dữ liệu (nguồn đa dạng, chất lượng, dữ liệu trễ, trùng lặp, phiên bản)

### 1.1. "0.0 triệu" nghĩa là lương thỏa thuận (2026-10-19)

- **Vấn đề:** sau khi nạp 48.092 tin VietJobs, tỉ lệ tin "thỏa thuận" ở gold bằng 0 – trái với thực tế thị trường.
  Xem dữ liệu gốc: tin thỏa thuận được ghi thành `"0.0 triệu"`, bộ chuẩn hóa hiểu là lương 0 rồi loại vì ngoài khoảng hợp lệ.
- **Đã thử:** (a) coi mọi lương 0 là thiếu – mất thông tin "thỏa thuận"; (b) sửa ở dbt – logic chuẩn hóa nằm hai nơi.
- **Giải pháp:** quy tắc trong `spark-jobs/normalize.py`: chuỗi lương toàn số 0 → `salary_is_negotiable = true`; thêm ca
  kiểm thử `("0.0 triệu", …)` trong `tests/test_normalize.py`. Tỉ lệ thỏa thuận theo cấp bậc sau sửa: 0,2–0,5.
- **Điều rút ra:** mỗi nguồn có quy ước riêng – phải đọc mẫu dữ liệu gốc trước khi viết quy tắc, và giữ một nơi duy nhất
  cho logic chuẩn hóa.

### 1.2. Địa điểm ghi theo quận/huyện, thành phố cũ (2026-10-19 → 10-20)

- **Vấn đề:** chỉ 93,7% tin ánh xạ được về 34 tỉnh sau sắp xếp 2025; phần còn lại là "bắc từ liêm", "quận 7", "tp vinh"…
- **Đã thử:** (a) so khớp mờ (fuzzy) – dễ nhầm "vinh" với "vĩnh long"; (b) danh sách alias theo dữ liệu thật.
- **Giải pháp:** truy vấn `scripts/check-locations.sql` liệt kê chuỗi chưa ánh xạ nhiều nhất → thêm alias vào
  `dbt/seeds/locations_2025.csv` (một file dùng chung cho Spark và dbt), kiểm thử "vĩnh long" không nhầm "vinh".
  Kết quả: 0,937 → 0,985; còn lại chủ yếu là địa điểm nước ngoài (san francisco, new york) – cố ý để trống.
- **Điều rút ra:** đo độ phủ trước, sửa theo tần suất (vài chục alias phủ gần hết phần thiếu); quy tắc tường minh dễ
  kiểm thử hơn so khớp mờ.

### 1.3. Trùng lặp khi một tin đến qua hai đường

- **Vấn đề:** cùng 5.000 tin vào bronze qua batch (`backfill.vietjobs`) và streaming (`jobs.raw.vietjobs.v1`); bronze có
  thêm hàng chục nghìn dòng trùng sau các lần thí nghiệm.
- **Đã thử:** khử trùng ở bronze – mất tính append-only, khó tái lập.
- **Giải pháp:** bronze giữ nguyên mọi bản ghi; silver `MERGE INTO` theo `job_uid = sha1(source:source_job_id)`, lấy bản
  crawl mới nhất. Kiểm chứng: GX `expect_column_values_to_be_unique(job_uid)` đạt, silver 48.095 dòng (48.092 + 3 tin mẫu)
  dù bronze nhiều hơn nhiều.
- **Điều rút ra:** chọn khóa tự nhiên ổn định sớm; khử trùng ở tầng có ngữ nghĩa (silver), không ở tầng thô.

### 1.4. Dữ liệu đến trễ

- **Vấn đề:** crawler có thể gửi tin với `crawl_ts` cũ (mạng chậm, chạy lại). Đếm theo thời điểm nhận sẽ sai cửa sổ.
- **Đã thử:** đếm theo `ingest_ts` – đơn giản nhưng sai ngữ nghĩa; không giới hạn độ trễ – state lớn mãi.
- **Giải pháp:** `stream_province_windows.py` dùng event time `crawl_ts` + watermark 10 phút; tin trễ hơn bị bỏ và được đếm
  (`numRowsDroppedByWatermark`). Kiểm thử trên luồng thật (file source) trong `tests/test_stream_province_windows.py`.
  Trên cụm (2026-10-24, `replay-vietjobs.sh 3000 50 --late-every 10`: 3.000 tin, 1/10 lùi `crawl_ts` 20 phút): watermark
  luôn bằng `crawl_ts` lớn nhất trừ 10 phút (10:54:21 → 10:55:16 UTC), các batch có tin trễ báo bỏ 8, 4 và 7 dòng; state tăng
  từ 31 lên 57 dòng khi mở cửa sổ mới. Số "bỏ" đếm sau bước gộp một phần – theo (cửa sổ, tỉnh), không theo từng tin –
  nên nhỏ hơn nhiều so với ~300 tin trễ đã gửi. Log lần này thiếu batch 1, 3, 6 (job chỉ in batch mới nhất mỗi 15 giây,
  đã sửa để in mọi batch), nên tổng số dòng bị bỏ của cả lượt chưa đầy đủ.
- **Điều rút ra:** watermark là đánh đổi giữa độ đầy đủ và kích thước state – phải chọn theo độ trễ thực tế của nguồn.

### 1.5. Tinix ghi địa chỉ đầy đủ, GX chặn pipeline (2026-12-08, `eb06b53`)

- **Vấn đề:** sau khi nạp ~560 nghìn tin Tinix, GX báo 15,43 % tin silver không có tỉnh (ngưỡng ≤ 10 %); riêng Tinix
  chỉ 83,3 %. Xem 40 giá trị gốc nhiều nhất trong số tin thiếu: đều là địa chỉ công ty ("… - Phường Bến Nghé - Quận 1 -
  TP. Hồ Chí Minh", "198 Hoàng Văn Thụ Phường 9 Phú Nhuận"). Bộ chuẩn hóa chỉ tách theo dấu phẩy và so khớp nguyên đoạn.
- **Đã thử:** (a) hạ ngưỡng GX – che lỗi code thành "đặc điểm dữ liệu"; (b) ngưỡng riêng cho Tinix – như (a);
  (c) tìm tên tỉnh ở bất kỳ đâu trong chuỗi – "Phường Hiệp Bình Phước" (Thủ Đức) thành tỉnh Bình Phước, "Hai Ba Trung
  St., … HCMC" thành Hà Nội.
- **Giải pháp:** `normalize.address_location`: khi cách cũ không ra tỉnh, tách thêm theo gạch có khoảng trắng, xét
  từ phải sang trái (địa chỉ Việt Nam ghi từ nhỏ đến lớn), nhận cụm từ cuối đoạn chỉ khi đứng sau từ chỉ cấp hành chính
  hoặc số; Q./Dist./District → quận. 12 ca kiểm thử lấy từ địa chỉ thật. Kết quả: Tinix 83,3 % → 95,6 %, GX 15/15.
- **Điều rút ra:** cổng chất lượng hỏng thì xem dữ liệu gốc trước khi quyết định sửa ngưỡng hay sửa code; nguồn mới
  có định dạng mới – quy tắc đúng với nguồn cũ có thể sai hẳn với nguồn mới.

## 2. Xử lý dữ liệu với Spark (tối ưu job, bộ nhớ, partition)

### 2.1. Image Spark dùng Python 3.10, máy dev dùng 3.12

- **Vấn đề:** job chạy được ở máy dev nhưng lỗi trong cụm: `datetime.UTC` chỉ có từ Python 3.11.
- **Giải pháp:** dùng `timezone.utc`; khi chọn thư viện cho image (pymongo, pyarrow), giải phụ thuộc cho đúng Python 3.10
  (`uv pip compile --python-version 3.10`) – vì vậy image pin `pymongo 4.18.3`, `pyarrow 25.0.1` khác bản trong `uv.lock`.
- **Điều rút ra:** kiểm thử phải chạy trên cùng phiên bản runtime với cụm, hoặc ít nhất giải phụ thuộc theo runtime đó.

### 2.2. Không trộn được pandas UDF tổng hợp với hàm có sẵn (2026-10-23, khi viết job phân tích)

- **Vấn đề:** Spark không cho trộn pandas UDF tổng hợp với hàm tổng hợp thường trong cùng một `agg`
  (`groupBy().agg(countDistinct(...), trimmed_mean(...))`). Ngoài ra khai báo kiểu trả về bằng chuỗi `"double"` làm import
  module lỗi `SESSION_OR_CONTEXT_NOT_EXISTS` khi chưa có SparkSession (gặp trong kiểm thử).
- **Giải pháp:** tính hai phần riêng rồi join theo khóa nhóm (`analytics_spark.salary_by_province`); khai báo kiểu trả về
  bằng `DoubleType()` thay vì chuỗi `"double"` để import module không cần SparkSession.
- **Điều rút ra:** pandas UDF chạy theo đường thực thi riêng (Arrow) – thiết kế phép tổng hợp theo giới hạn đó.

### 2.3. Bộ nhớ: driver + executor trên máy 16 GB

- **Vấn đề:** mỗi job Spark cluster mode cần driver + executor (~1,4 GB mỗi pod với 1 GB heap + overhead 40% cho PySpark).
- **Giải pháp:** profile `lite` chạy local mode (`EXECUTORS=0`, một pod) cho máy 8 GB; DAG xếp các task Spark tuần tự.
- **Điều rút ra:** overhead bộ nhớ của PySpark (tiến trình Python cạnh JVM) đáng kể – phải tính vào khi đặt limit pod.

### 2.5. Cache cả dòng thay vì chỉ cột cần (2026-12-11)

- **Vấn đề:** `spark_analytics` chạy tốt với ~50 nghìn tin, nhưng với ~600 nghìn tin Tinix executor bị `OOMKilled`
  4 lần sau 17 phút. Hàm `job_rows` lọc silver rồi `persist` – nguyên dòng, gồm mô tả, yêu cầu, quyền lợi (vài KB mỗi
  tin), trong khi phân tích chỉ dùng 5 cột.
- **Đã thử:** (a) tăng bộ nhớ executor – che vấn đề, tốn RAM máy; (b) bỏ cache – mỗi phép tổng hợp đọc lại silver.
- **Giải pháp:** `select` đúng 5 cột trước khi `persist` (Spark tự bỏ cột thừa khi đọc Parquet/Iceberg, nhưng không
  bỏ cột của DataFrame đã cache); thêm bộ nhớ ngoài heap cho grouped pandas UDF. Kiểm thử khóa danh sách cột.
- **Điều rút ra:** chiếu cột (projection) trước khi cache; cache là "chụp" nguyên kế hoạch tại điểm đó.

### 2.6. Tìm bước chậm của `spark_analytics`: đo trước, sửa sau (2026-12-12)

- **Vấn đề:** `spark_analytics` mất 17–20 phút mỗi giờ với ~600 nghìn tin, phần lớn thời gian của DAG.
- **Đã thử:** (a) đoán MLlib là nguyên nhân, lấy mẫu 100 nghìn tin cho mô hình – chỉ bớt 13 % (20 m 28 s → 17 m 50 s);
  (b) đo thời gian từng bước: `salary_model` 403 s → chỉ huấn luyện lại mỗi 24 giờ, task còn 11 m 25 s; (c) đo tiếp
  phần ghi: `write_mongo` 528,6 s, trong đó collection `salary_by_province` (34 dòng!) 526,5 s – Spark lười nên
  phép tổng hợp chạy lúc `collect()` để ghi, không phải lúc "tính".
  (d) giả thuyết thứ hai: một `agg` gộp `countDistinct(job_uid)` với `percentile_approx` (Spark viết lại thành
  Expand). Tách thành ba phép tổng hợp – tái hiện cục bộ 650 nghìn dòng trên 2 partition: 75,9 s → 8,8 s – nhưng trên
  cụm **vẫn 565,2 s**: log cho thấy một stage 2 task × ~280 s. Bản tái hiện đầu không giống cụm (2 partition, 2 lõi).
- **Nguyên nhân:** tái hiện lại đúng cấu hình cụm (31 partition như bảng silver, 1 lõi executor, cache) rồi bỏ dần
  từng phần: mỗi phép tổng hợp riêng 2–4 s, join cả ba 11,2 s, mỗi window riêng 7–12 s, nhưng **ba window chồng
  lên kế hoạch lười của ba phép tổng hợp** (một window không phân vùng) mất 292,8 s. Tính trước 34 dòng rồi mới áp
  window: 12,5 s.
- **Giải pháp:** `salary_by_province` collect 34 dòng tổng hợp về driver, tạo lại DataFrame rồi mới áp window
  (dense_rank theo vùng, tỉ trọng, cộng dồn) – cục bộ 292,8 s → 11,3 s; trên cụm (12/12 18:49, image `0.1.0-b6f9f5f`) 565,2 s → **60,8 s**, cả task
  `spark_analytics` từ 20 m 28 s (11/12) còn **4 m 26 s**. Giữ cả việc tách phép
  tổng hợp và đo từng bước.
- **Điều rút ra:** đo từng bước trước khi tối ưu – hai lần đoán đầu (MLlib, Expand) đều chỉ đúng một phần; bản tái
  hiện phải giống môi trường thật (số partition, số lõi, cache) mới tin được; với kết quả nhỏ (vài chục dòng) nên
  tính xong rồi mới chồng phép tính phức tạp, đừng để optimizer gộp cả chuỗi lười.

### 2.4. OOMKilled vì bộ nhớ ngoài heap, không phải heap (2026-12-08, `83f079f`, `055b4a8`)

- **Vấn đề:** nạp Tinix năm 2025 (160.382 tin) và chạy `silver_job_postings` trên ~600 nghìn tin: pod executor bị
  `OOMKilled` (exit 137) ba lần liên tiếp → Spark dừng job ("Max number of executor failures (3)", driver exit 11).
  Năm 2022–2024 (≤ 159 nghìn tin) chạy được với cùng cấu hình.
- **Đã thử:** (a) `.cache()` → `persist(DISK_ONLY)` – sửa được bước nạp, chưa đủ cho silver; (b) chia phần bronze mới
  thành nhóm job_uid (`--chunks 8`) – vẫn chết ngay nhóm đầu, tức vấn đề không ở lượng dữ liệu mỗi lần; (c) tăng heap
  `EXECUTOR_MEMORY=2g` – không giúp vì K8s giết pod theo tổng bộ nhớ container, Java chưa báo OutOfMemoryError.
- **Giải pháp:** phần tràn là bộ nhớ **ngoài heap**: worker Python của UDF chuẩn hóa / mapInPandas và bộ đệm giải nén
  Parquet. Giảm heap, tăng `spark.executor.memoryOverhead`: 1536m + 1536m cho job JVM/UDF, 1g + 2g cho `enrich_jobs`
  (gần như toàn Python); driver chỉ 1g (chỉ điều phối). Tổng pod vẫn ~3 GB, vừa 4,7 GB RAM trống. Đưa vào DAG
  (`HEAVY_MEMORY`, `PYTHON_HEAVY_MEMORY` trong `airflow/dags/joblens_spark.py`).
- **Điều rút ra:** `OOMKilled` (exit 137) khác `java.lang.OutOfMemoryError`: cái đầu là giới hạn container, thường do
  Python/native. Đọc lý do chết trước khi tăng bộ nhớ, và chia bộ nhớ theo loại việc của job.

## 3. Xử lý luồng (exactly-once, cửa sổ, state, phục hồi)

### 3.1. Micro-batch chạy lâu hơn chu kỳ trigger (2026-10-23)

- **Vấn đề:** thí nghiệm lần 1 (trigger 10 giây, 100 tin/giây, 5.000 tin): streaming chỉ ghi 2 file trong ~50 giây gửi;
  độ trễ p50 46,2 giây – mỗi micro-batch có dữ liệu chạy lâu hơn 10 giây.
- **Đã thử:** đo lại cùng trigger 10 giây khi cụm ít việc hơn: p50 9,8 s (04/11, 100 tin/giây) và 10,1 / 14,5 / 15,0 s
  (16/12, 50 / 200 / 400 tin/giây). Từ 14/12 thời gian xử lý mỗi micro-batch đọc được từ metric `latency` của query
  `bronze_jobs` trên Prometheus: 331 ms lúc đo – nhỏ hơn nhiều so với chu kỳ 10 giây.
- **Giải pháp:** không cần tăng executor – micro-batch hiện vừa chu kỳ; lần 1 chậm vì cụm đang chạy nhiều thành phần
  cùng lúc (suy ra từ số đo sau, không đo trực tiếp lúc đó). p95 cả ba lần đều đạt chỉ tiêu ≤ 2 phút.
- **Điều rút ra:** trigger chỉ là chu kỳ tối thiểu; độ trễ thật = thời gian xử lý micro-batch. Đo trước khi chọn trigger.

### 3.2. Ghi idempotent cho sink ngoài Spark

- **Vấn đề:** `foreachBatch` có thể chạy lại cùng micro-batch sau sự cố → sink cộng dồn sẽ đếm hai lần.
- **Giải pháp:** ghi giá trị tuyệt đối của cửa sổ (output mode `update`) và upsert theo `_id = "<đầu cửa sổ>|<mã tỉnh>"`.
  Bronze (Iceberg): commit theo micro-batch + checkpoint offset – sau này phát hiện chưa đủ, xem 3.4.
- **Điều rút ra:** exactly-once đầu-cuối = nguồn phát lại được + checkpoint + sink idempotent; thiếu một trong ba là mất.

### 3.3. Chi phí thường trực của streaming

- **Vấn đề:** job streaming giữ ~1,4 GB RAM kể cả khi không có tin (đo 1.377 MiB, 2026-10-23).
- **Giải pháp:** trên máy dev tắt streaming khi không demo (`demo-mode.sh airflow`); ghi vào ADR như chi phí của Kappa.
- **Điều rút ra:** so sánh batch/streaming phải tính cả chi phí cố định, không chỉ chi phí theo lượng dữ liệu.

### 3.4. `foreachBatch` + append chỉ là at-least-once (2026-12-08, `<commit>`)

- **Vấn đề:** bài 3.2 ghi bronze "exactly-once nhờ checkpoint + commit Iceberg". Đọc lại khi chuẩn bị thử chịu lỗi: Spark
  ghi batch vào Iceberg rồi mới ghi checkpoint. Driver chết giữa hai bước thì lần chạy lại xử lý lại đúng batch đó
  (cùng offset) và `append` thêm lần nữa → dòng trùng trong bronze.
- **Đã thử:** (1) dựa vào silver khử trùng theo `job_uid` – che được ở silver nhưng bronze vẫn sai số đếm, đối soát
  Kafka ↔ bronze (thí nghiệm F1) không còn đúng; (2) `MERGE` chỉ chèn theo `(kafka_partition, kafka_offset)` – đúng nhưng
  mỗi micro-batch quét cả bảng bronze (~600 nghìn dòng sau Tinix), chi phí tăng theo kích thước bảng.
- **Giải pháp:** mỗi lần ghi gắn khóa `<query id>:<batch id>` vào summary snapshot Iceberg; trước khi ghi tìm khóa trong
  bảng metadata `jobs_raw.snapshots` (`bronze_jobs.append_once`) – chi phí theo số snapshot, không theo số dòng. Query id
  lấy từ local property `sql.streaming.queryId`, giữ nguyên qua restart vì nằm trong checkpoint. Kiểm bằng
  `scripts/test-exactly-once.sh` hai kịch bản: giết driver ngẫu nhiên, và tự sập đúng sau commit Iceberg trước
  checkpoint. Kết quả (11/12/2026, 3.000 tin Tinix 2026, 50 tin/s): giết driver khi đã ghi 2.200 → bronze đủ 3.000,
  0 trùng, bắt kịp sau 151 s; tự sập sau commit khi đã ghi 1.200 → đủ 3.000, 0 trùng, 1 batch được nhận ra là đã ghi
  và bỏ qua – đúng tình huống mà bản cũ sẽ ghi trùng.
- **Điều rút ra:** exactly-once là tính chất của cả đường đi, không của từng thành phần: nguồn phát lại được +
  checkpoint + sink idempotent theo batch. Phải thử bằng cách làm sập đúng chỗ, không suy ra từ tài liệu.

### 3.5. Kafka giữ dữ liệu khi job đọc chưa chạy (2026-12-08)

- **Vấn đề:** replay 46.727 tin Tinix 2026 vào `jobs.raw.tinix.v1` xong mới phát hiện job streaming `bronze_jobs`
  chưa được bật – bronze không có dòng nào của đường luồng.
- **Đã thử:** (a) replay lại – gửi trùng vào topic; (b) bật streaming liên tục rồi đợi.
- **Giải pháp:** dữ liệu vẫn nằm trong topic (giữ 7 ngày); chạy `bronze_jobs --once` – đọc từ offset chưa xử lý, ghi
  hết rồi tự dừng. Kết quả: bronze nhận đủ 46.727 dòng của `jobs.raw.tinix.v1`, `rows = ids` (không trùng).
- **Điều rút ra:** Kafka tách nơi gửi và nơi đọc – hai bên không cần chạy cùng lúc; retention của topic là cửa sổ
  để phục hồi khi phía đọc dừng.

## 4. Lưu trữ (định dạng, phân vùng, nén, dữ liệu nóng/lạnh)

### 4.1. File nhỏ do streaming

- **Vấn đề:** mỗi micro-batch sinh ít nhất một file Parquet mỗi phân vùng; truy vấn phải mở nhiều file.
- **Giải pháp:** task `iceberg_maintenance` (`rewrite_data_files` binpack 128 MB, `rewrite_manifests`, `expire_snapshots`
  giữ 10 bản) chạy trong DAG; Grafana theo dõi số file và kích thước trung bình. Không chạy `remove_orphan_files` khi
  streaming đang ghi (có thể xóa file chưa commit). Số file trước/sau: 13 → 8 file, kích thước TB 2.609 → 4.226 KB, số dòng 76.199 không đổi (2026-11-04, toàn bảng bronze sau lượt streaming trigger 10 s); chỉ gộp được trong từng phân vùng.
- **Điều rút ra:** lakehouse cần bảo trì định kỳ như cơ sở dữ liệu; compaction an toàn với ghi đồng thời nhờ snapshot.

### 4.2. Kiểu dữ liệu thời gian khác nhau giữa các tầng (2026-10-23)

- **Vấn đề:** script thí nghiệm gọi `from_iso8601_timestamp(crawl_ts)` → Trino báo lỗi: `crawl_ts` trong bronze đã là
  `TIMESTAMP` (Spark parse khi nạp), chỉ trong message Kafka mới là chuỗi.
- **Giải pháp:** dùng thẳng cột; mốc thời gian dạng chuỗi của script mới cần parse.
- **Điều rút ra:** đọc contract bảng (`joblens/schemas/tables/bronze/jobs_raw.yaml`) thay vì đoán theo message.

### 4.3. UPDATE toàn bảng trên merge-on-read làm Trino OOM khi đọc (2026-12-08, `eb06b53`)

- **Vấn đề:** sau khi nạp Tinix, truy vấn đếm đơn giản trên `silver.job_postings` làm Trino bị giết (exit 137).
  Job silver MERGE tin mới với `is_active = true` rồi UPDATE tin cũ thành false – với tin 2022–2025 là toàn bộ bảng.
  Bảng đặt `write.update.mode = merge-on-read` nên UPDATE ghi một dòng xóa cho mỗi tin (~560 nghìn) cộng bản mới.
- **Đã thử:** (a) chuyển bảng sang copy-on-write – mỗi micro-batch nhỏ phải ghi lại cả file; (b) tăng bộ nhớ Trino –
  máy không dư.
- **Giải pháp:** compaction (`maintenance_iceberg`) áp các dòng xóa vào file dữ liệu ngay; sửa job tính `is_active`
  trong lúc MERGE (`build_updates(stale_days=…)`) để nạp lớn không sinh UPDATE toàn bảng. Bảo trì thêm
  `silver.job_skills`, `silver.job_benefits` vì `enrich_jobs` ghi tăng dần bằng DELETE + append.
- **Điều rút ra:** merge-on-read rẻ khi ghi nhưng chuyển chi phí sang lúc đọc; thao tác chạm cả bảng phải đi kèm
  compaction, hoặc tránh ngay từ thiết kế.

## 5. Tích hợp hệ thống (khám phá dịch vụ, xử lý lỗi, …)

### 5.1. Helm hook kẹt với `--wait` (Lakekeeper 2026-10-17; áp dụng trước cho Airflow 2026-10-20)

- **Vấn đề:** cài Lakekeeper, `helm upgrade --install --wait` treo tới hết thời gian chờ: pod chờ job migrate DB, còn job
  migrate là hook post-install chỉ chạy sau khi helm hết chờ → vòng chờ. Airflow có cấu trúc tương tự nên cấu hình sẵn.
- **Giải pháp:** Lakekeeper `helmWait: true`; Airflow `migrateDatabaseJob.useHelmHooks: false` và xóa job cũ trước mỗi
  lần nâng cấp (spec Job bất biến).
- **Điều rút ra:** hiểu vòng đời Helm (hook vs tài nguyên thường) trước khi dùng `--wait` trong script tự động.

### 5.1b. MongoDB "sẵn sàng" nhưng từ chối kết nối (2026-10-23)

- **Vấn đề:** lần cài đầu, tạo user ứng dụng lỗi `ECONNREFUSED 127.0.0.1:27017` dù readiness probe đã đạt. Image mongo
  chạy một mongod tạm để tạo user root rồi tự khởi động lại – probe đạt đúng trong pha tạm đó.
- **Giải pháp:** script thử lại 12 lần × 5 giây; chạy lại lần hai thì thành công.
- **Điều rút ra:** "ready" của Kubernetes chỉ đúng bằng probe; bước khởi tạo phải tự chịu lỗi tạm thời (retry).

### 5.2. Bộ lọc thời gian của Grafana–Trino lệch múi giờ (2026-10-20)

- **Vấn đề:** ô "tin nạp theo 10 giây" báo *No data* dù bronze tăng. Plugin Trino chèn mốc thời gian dạng `TIMESTAMP '…'`
  không kèm múi giờ.
- **Giải pháp:** lọc theo epoch giây (`$__unixEpochFilter(to_unixtime(...))`) – không phụ thuộc múi giờ phiên.
- **Điều rút ra:** luôn so sánh thời gian bằng giá trị có múi giờ hoặc epoch khi đi qua nhiều hệ thống.

### 5.3. Phiên bản chart không tồn tại

- **Vấn đề:** SeaweedFS chart 4.48.2 (đúng bản ứng dụng) chưa được phát hành; cài lỗi.
- **Giải pháp:** `helm search repo seaweedfs --versions` → pin 4.48.0; ghi vào `deploy/compat.md`.
- **Điều rút ra:** pin phiên bản *chart* và *ứng dụng* riêng, kiểm tra bản có thật trước khi ghi vào tài liệu.

### 5.4. Repo mô hình đổi hướng giữa chừng (2026-12-07, `a527390`)

- **Vấn đề:** ngày 06/12 nhóm Web Mining gỡ crawler và các image batch, lấy bộ Tinix làm dữ liệu chính. Ba task
  `mining_*` của DAG gọi image không còn tồn tại; không còn nguồn sự kiện thật vào Kafka.
- **Đã thử:** (1) giữ image cũ theo commit ghim – chạy được nhưng mô hình không còn ai bảo trì và không áp dụng cho dữ
  liệu Tinix; (2) nhận file kết quả của WM rồi nạp vào silver – tin mới qua luồng không bao giờ có kỹ năng.
- **Giải pháp:** Spark job `enrich_jobs` chạy nguyên trạng từ điển kỹ năng và luật đãi ngộ của WM (thư viện ghim commit,
  chép vào image Spark) bằng `mapInPandas`; Tinix vào theo hai đường (lô cho lịch sử, Kafka cho năm 2026). Hợp đồng sửa
  ở `joblens` trước (PR #7: nguồn `tinix`, đổi bên ghi hai bảng silver) rồi mới sửa repo này
  ([`../adr/0002-tinix-du-lieu-chinh.md`](../adr/0002-tinix-du-lieu-chinh.md)).
- **Điều rút ra:** ghép qua hợp đồng (schema, bảng, commit ghim) chứ không qua mã của nhau làm việc đổi hướng chỉ tốn
  một ngày: đổi bên ghi trong contract, không đổi cột nào, gold và app không phải sửa.

### 5.5. Template Airflow hỏng vì bị bọc nháy shell trước khi render (2026-12-09, `a4b3b21`)

- **Vấn đề:** lần chạy DAG đầu tiên sau khi nạp Tinix, `enrich_jobs` hỏng ngay:
  `CAST_INVALID_INPUT '""' → TIMESTAMP`. Log task còn cho thấy Airflow vẫn chạy image Spark cũ (`0.1.0-34476a0`).
- **Đã thử:** (a) sửa trong `enrich_jobs` để bỏ qua `""` – che lỗi ở nơi khác; (b) xem lệnh bash thật trong mô tả pod.
- **Giải pháp:** `spark_submit_script` bọc tham số bằng `shlex.quote` **trước** khi Airflow render Jinja, nên nháy đơn
  trong template (`'' if …`) bị biến thành `'"'"'` và chuỗi rỗng ra thành hai ký tự `""`. Template chỉ dùng nháy kép;
  kiểm thử render như Airflow (`StrictUndefined`) rồi cho bash đọc tham số. Image cũ: Variable `joblens_spark_image`
  chỉ cập nhật khi chạy lại `deploy/airflow/install.sh` – thêm vào quy trình sau mỗi lần sửa code Spark.
- **Điều rút ra:** khi hai lớp xử lý chuỗi chồng nhau (template + shell), kiểm thử kết quả cuối cùng mà chương trình
  nhận được, không kiểm từng lớp riêng.

## 6. Tối ưu hiệu năng (cache, truy vấn, cấp phát tài nguyên, nút thắt)

### 6.0. Trino khởi động lại giữa lần dbt build (2026-10-23 01:47)

- **Vấn đề:** `dbt_build_gold` lỗi "Connection refused" tới Trino khi seed và mart chạy song song (dbt 2 luồng); pod
  coordinator bắt đầu lại lúc 01:49. Nguyên nhân không còn xem được (Kubernetes chỉ giữ lần khởi động lại gần nhất), khả
  năng cao là vượt limit bộ nhớ: limit 1792Mi chỉ hơn heap 1400M khoảng 0,4 GB.
- **Giải pháp:** limit 2304Mi (chừa ~0,9 GB ngoài heap); dbt trong cụm chạy 1 luồng. Lần chạy sau (21:41): dbt xanh.
- **Điều rút ra:** limit container của ứng dụng JVM = heap + bộ nhớ ngoài heap; ghi nhận nguyên nhân ngay khi lỗi
  (`kubectl describe pod … | grep -A4 "Last State"`) trước khi khởi động lại cụm.

### 6.1. Nạp image vào k3d mất vài phút mỗi lần chạy job

- **Vấn đề:** "thời gian job" batch 468 giây chủ yếu là `k3d image import` image Spark ~2 GB vào từng node (lần đo
  2026-10-23); mỗi `submit.sh` đều nạp lại.
- **Giải pháp:** `deploy/lib.sh build_import` so ID image trên từng node (crictl), trùng thì bỏ qua. Hiệu quả: "thời gian job" batch 5.000 tin 468 s (23/10, có nạp image) → 130 s và 124 s (04/11) →
  151 s (16/12) khi image đã có sẵn trên node (`benchmarks/batch_vs_streaming.md`).
- **Điều rút ra:** đo từng bước của "thời gian chạy" trước khi tối ưu – nút thắt nằm ở triển khai, không phải Spark.

### 6.2. Broadcast join cho bảng tỉnh

- **Vấn đề:** join tin (48 nghìn dòng, sau explode nhiều hơn) với 34 tỉnh; dữ liệu lệch – Hà Nội 21.929 và TP.HCM 18.332 tin.
- **Giải pháp:** `F.broadcast(dim)` → `BroadcastHashJoin`, không shuffle bảng lớn, không bị partition lệch; kiểm tra bằng
  plan (`plan_checks.broadcast_join`).
- **Điều rút ra:** bảng nhỏ + khóa lệch → broadcast; hai bảng lớn → sort-merge (AQE tách partition lệch).

### 6.3. dbt gold vượt bộ nhớ Trino: CTE không được lưu tạm (2026-12-09)

- **Vấn đề:** `dbt_build_gold` hỏng hai lần với Tinix. Lần 1: Trino "Connection refused" giữa `dim_company` (dbt chạy
  song song `spark_analytics`). Lần 2: `mart_benefit_share_yearly` vượt 600 MB/node (HashAggregation 346 MB +
  HashBuilder 132 MB), sau đó Trino ngừng phản hồi. `dim_company` lần 2 xong (105.481 dòng, 14,9 s).
- **Đã thử:** (a) tăng `query.maxMemoryPerNode` – heap Trino 1400M, tăng thêm thì container dễ bị giết; (b) chạy DAG
  tuần tự – cần nhưng chưa đủ.
- **Giải pháp:** DAG tuần tự (`enrich → dbt → spark_analytics → maintenance`). Trino không lưu tạm CTE: mart theo năm
  dùng phần đếm 3–6 lần (grid, wilson, năm trước) nên phép nối silver × kỹ năng/đãi ngộ chạy lại từng ấy lần cùng
  lúc, và bỏ trùng sau khi nối 3,28 triệu dòng. Tách bảng trung gian `staging.int_skill_job_counts`,
  `staging.int_benefit_job_counts`: bỏ trùng (job_uid, nhóm) trước khi nối, nối một lần; mart chỉ đọc bảng nhỏ.
  Lần chạy 11/12 (đã có bảng trung gian): các bảng staging và mart theo năm xong trong vài giây (int_unique_jobs
  500.981 dòng, 4,2 s), nhưng `mart_salary_role_region` vượt trần: `count(distinct job_uid)` trên 8 grouping set →
  MarkDistinct 367 MB. Viết lại không dùng distinct (nhóm có tỉnh đếm mọi dòng, nhóm 'ALL' tỉnh chỉ đếm dòng tỉnh đầu
  tiên của tin). Sau sửa, dbt xanh một lần (PASS=70) nhưng lần sau pod Trino bị **OOMKilled** giữa chừng (33 lần khởi
  động lại) – không phải truy vấn vượt trần (lỗi đó Trino báo rõ, không chết) mà tràn bộ nhớ ngoài heap của container.
  Nâng limit 2304Mi → 3 GiB (giữ heap 1400M), `MALLOC_ARENA_MAX=2`, dbt tự thử lại. Kết quả: các lượt `joblens_pipeline`
  11–12/12 đều 8/8 xanh, task dbt 1 m 46 s; số lần Trino khởi động lại trong một lượt chưa ghi: `<cần đo>`. Bài học kép: "Connection refused" từ Trino thì xem Last State
  của pod trước khi sửa SQL – cùng triệu chứng, hai nguyên nhân khác nhau (truy vấn vượt trần vs container OOM).
- **Điều rút ra:** trên engine không materialize CTE, CTE dùng nhiều lần là truy vấn chạy nhiều lần; với dữ liệu lớn,
  tách phần nặng thành bảng trung gian. Bỏ trùng trước khi nối để bảng băm nhỏ.

## 7. Giám sát và gỡ lỗi (metrics, cảnh báo, log, tìm nguyên nhân gốc)

### 7.1. Script thí nghiệm thoát im lặng (2026-10-23)

- **Vấn đề:** script benchmark dừng sau bước batch, không báo lỗi. Hai lần chạy mới tìm ra.
- **Đã thử:** in tiến độ ra màn hình; thêm `trap ERR` in dòng lỗi → lộ ra `kill "$SAMPLER"` thất bại.
- **Giải pháp:** vòng lấy mẫu `kubectl top` (subshell) kế thừa `set -e`: metrics-server vừa khởi động lại làm một lệnh
  lỗi → vòng chết → `kill` thất bại → cả script dừng. Tắt errexit trong vòng lấy mẫu; không có mẫu thì ghi "–", không ghi 0.
- **Điều rút ra:** script tự động phải báo *ở đâu* nó dừng; số đo thiếu phải hiện là thiếu, không phải 0.

### 7.2. Không đọc được log task trên giao diện Airflow (2026-10-23)

- **Vấn đề:** "Could not read served logs … Read timed out" khi scheduler bận.
- **Giải pháp:** đọc trực tiếp: `kubectl logs` pod task (pod lỗi được giữ lại), hoặc file log trong pod scheduler.
- **Điều rút ra:** biết đường dẫn log ở mọi tầng (pod, file, giao diện); giao diện chỉ là một cách xem.

### 7.3. spark-submit cluster mode báo xong khi job đã lỗi (2026-12-08, `6275679`)

- **Vấn đề:** lần đầu nạp Tinix, `submit.sh` in "finished" nhưng bronze không có dòng nào; log driver có
  `ClassNotFoundException S3AFileSystem` (image không có Hadoop S3A, chỉ Iceberg S3FileIO).
- **Đã thử:** (a) thêm hadoop-aws vào image – image nặng thêm, lệch phiên bản Hadoop; (b) đọc log driver bằng tay
  sau mỗi lần chạy.
- **Giải pháp:** đọc parquet theo row group bằng pyarrow S3FileSystem trong `mapInPandas`; `submit.sh` lấy trạng thái
  pod driver sau khi spark-submit trả về, in các dòng lỗi và thoát mã 1 nếu khác `Succeeded`.
- **Điều rút ra:** ở cluster mode, mã thoát của spark-submit chỉ nói việc nộp job thành công; kết quả thật nằm ở pod
  driver – script phải kiểm nó.

### 7.4. Build image lỗi mà script cài vẫn chạy tiếp (2026-12-12)

- **Vấn đề:** chạy `deploy/airflow/install.sh` lúc DAG theo lịch đang chạy `spark_analytics`: WSL còn 101 MiB trống,
  node `k3d-joblens-agent-1` NotReady, API server không trả lời trong 32 s (`failed to download openapi`). Lần chạy
  lại, `docker build` của image Spark lỗi (`no such job` – BuildKit mất tiến trình khi thiếu RAM) nhưng script vẫn chạy
  tiếp tới `k3d image import` và build image dbt.
- **Nguyên nhân:** `build_import` được gọi trong `$(...)`; trong command substitution bash không áp dụng `set -e`, nên
  lỗi build bị nuốt.
- **Giải pháp:** `build_import` thoát bằng `exit 1` kèm thông báo khi build hoặc import lỗi; quy trình vận hành: tạm
  dừng DAG (`bash scripts/demo-mode.sh streaming`) trước khi cài lại, bật lại sau.
- **Điều rút ra:** `set -e` không bảo vệ lệnh trong `$(...)` – script triển khai phải kiểm lỗi tường minh ở bước
  nặng; và trên một máy, việc build/triển khai tranh RAM với chính pipeline đang chạy.

### 7.5. API server Airflow bị khởi động lại vì khởi động chậm hơn startup probe (2026-12-14)

- **Vấn đề:** `deploy/airflow/install.sh` treo ở bước `helm upgrade --wait`. Pod API server mới `0/1`, 5 lần khởi
  động lại trong 8 phút, mỗi lần kết thúc `Completed` (exit 0) – không phải lỗi mã.
- **Đã thử:** xem `Last State` (không phải OOMKilled), log `--previous` (không có traceback, banner uvicorn in ra
  sau ~60 s), sự kiện pod: `Startup probe failed: connection refused` rồi `failed startup probe, will be restarted`.
- **Nguyên nhân:** chart mặc định cho API server 6 × 10 s để mở cổng 8080. Lúc đó Spark đang chạy trên cùng máy và
  pod chỉ xin 100m CPU, nên nhập module Python mất ~60 s – kubelet giết đúng lúc sắp xong, vòng lặp không dứt.
- **Giải pháp:** `apiServer.startupProbe.failureThreshold: 18` (tới 3 phút) và xin 250m CPU trong Helm values.
- **Điều rút ra:** startup probe phải theo thời gian khởi động *trên máy bận nhất*, không phải máy rảnh; khi pod
  "chết" với exit 0, xem sự kiện probe trước khi tìm lỗi trong mã.

## 8. Mở rộng (ngang vs dọc, tự động, dự trù tài nguyên, chi phí)

### 8.1. Từ máy 16 GB xuống 8 GB (2026-10-20 → 10-22)

- **Vấn đề:** WSL 10 GB, còn trống 2 GB khi bật đủ thành phần; Grafana không lên.
- **Đã thử:** tăng RAM cho WSL (12 GB) – vẫn thiếu khi streaming + DAG cùng lúc.
- **Giải pháp:** đo bằng `kubectl top` (cả cụm ~5,3 GB nhàn rỗi sau tối ưu: Trino 771 MiB, Kafka 538 MiB) → Trino một node,
  Kafka heap 512 MB, replay bằng producer Python thay vì Spark, chế độ demo không chạy streaming và DAG cùng lúc. Profile
  `lite` cho máy 8 GB (ước tính 3–3,5 GB nhàn rỗi, `<cần đo>`); máy 4 GB: không đủ, dùng Codespaces.
- **Điều rút ra:** dự trù theo số đo, không theo bảng ước lượng; giảm cụm theo chiều dọc (bớt node, bớt heap) trước,
  mở rộng ngang (thêm Trino worker, executor) khi có máy lớn hơn – cấu hình đã tách theo profile.

### 8.2. Huấn luyện mô hình chiếm phần lớn thời gian DAG (2026-12-11 → 12-12)

- **Vấn đề:** `spark_analytics` là task dài nhất của `joblens_pipeline` (20 m 28 s): CrossValidator của MLlib fit 12 mô
  hình trên toàn bộ tin có lương ở *mỗi* lượt chạy giờ.
- **Giải pháp:** (1) huấn luyện trên mẫu băm 100 nghìn tin (`MODEL_MAX_ROWS`) – task còn 17 m 50 s; (2) chỉ huấn luyện
  lại sau 24 giờ (`--model-every-hours`, đọc lần gần nhất trong `analytics_runs`) – lượt bỏ qua mô hình cả DAG còn
  19 m 17 s so với 30 m 47 s lượt có huấn luyện (12/12).
- **Điều rút ra:** chi phí nên theo tần suất dữ liệu thật sự thay đổi: mô hình lương không cần học lại mỗi giờ; mẫu băm
  giữ kết quả ổn định giữa các lần chạy.

### 8.3. Chưa đo được mở rộng ngang trên một máy (2026-12)

- **Vấn đề:** muốn so 1 và 2 executor cho cùng job batch, nhưng với WSL 11 GiB, 2 executor cộng driver và các dịch vụ
  thường trực (Kafka, Trino, Airflow, MongoDB) không vừa bộ nhớ. Các job đo tháng 12 (ví dụ GraphFrames G13) chạy
  `EXECUTORS=0` – Spark local mode trong pod driver 2 GB.
- **Giải pháp tạm:** đo các tối ưu không cần thêm máy (bucketing bỏ shuffle, join, layout Iceberg, tăng dần); ghi mở
  rộng ngang là giới hạn của báo cáo.
- **Điều rút ra:** trên một máy, tài nguyên thường trực mới là trần – muốn đo mở rộng ngang phải có cụm nhiều máy thật
  (hoặc tắt bớt dịch vụ, khi đó số đo không còn đại diện cho hệ thống chạy đủ).

### 8.4. Chỉ số thông lượng bị chu kỳ trigger chi phối (2026-12-16)

- **Vấn đề:** thí nghiệm batch vs streaming lần 3: gửi 5.000 tin ở 400 tin/giây nhưng thông lượng đo được chỉ 199 dòng/s.
- **Nguyên nhân:** thông lượng = số dòng / (file cuối − sự kiện đầu); 5.000 tin gửi xong trong 12,5 s nhưng phải chờ
  micro-batch kế tiếp (trigger 10 s) mới ghi xong. Độ trễ p95 không tăng (22,2 → 19,3 s từ 50 → 400 tin/giây) –
  job vẫn theo kịp, chưa bão hòa.
- **Điều rút ra:** muốn tìm trần xử lý phải gửi đủ lâu để chu kỳ trigger không còn chiếm phần lớn thời gian đo (N lớn
  hơn nhiều lần tốc độ × trigger); chỉ số "theo kịp" đáng tin hơn là độ trễ có tăng dần hay không.

### 8.5. Ba ứng dụng streaming không vừa máy – gộp thành ba truy vấn trong một ứng dụng (2026-12-16)

- **Vấn đề:** buổi tập dượt demo chạy `bronze_jobs`, `stream_province_windows`, `stream_job_alerts` thành ba ứng dụng
  Spark (ba pod, ~2 GiB mỗi pod) cùng replay trên máy 11 GB: pod `job_alerts` chết (Error), lần nạp image lúc chạy lại bị
  hệ điều hành giết (exit 137), `bronze_jobs` không ghi dòng nào trong ~5 phút.
- **Đã thử:** bật lần lượt từng job thay vì song song – sửa được lỗi ba lần nạp image đụng nhau (container
  `k3d-joblens-tools` "already in use") nhưng không đủ RAM.
- **Giải pháp:** `spark-jobs/stream_demo.py` – một SparkSession chạy cả ba truy vấn (mỗi job tách hàm `start()` dùng
  chung cho chạy riêng lẫn chạy gộp). Mỗi truy vấn vẫn có checkpoint, trigger, tên metric riêng; driver, heap và worker
  Python dùng chung. Sau đó pod Spark ~1,4 GiB, WSL còn ~3 GiB trống; giết pod rồi chạy lại: cả ba đọc tiếp từ
  checkpoint, 0 dòng trùng ở bronze.
- **Điều rút ra:** trên cụm nhỏ, đơn vị tốn tài nguyên là JVM driver chứ không phải truy vấn – nhiều truy vấn luồng nhẹ
  nên chung một ứng dụng; tách ứng dụng khi cần cô lập lỗi hoặc mở rộng riêng. Kèm theo: build cùng mã hai lần vẫn có thể
  ra image id khác → k3d nạp lại 4,5 phút; lệnh demo ghim tag image sau lần build đầu (`JOBLENS_SPARK_IMAGE`).
- **Sau đó (17/12):** buổi chạy thử ở 200 tin/giây làm máy đứng hẳn (WSL dùng 1,2 GB swap, lệnh `kubectl` treo):
  luồng xử lý gấp 4 lần cùng lúc Grafana chạy ~10 truy vấn Trino mỗi 10 giây trên bảng bronze đang lớn dần (ô đếm
  trùng so cả 3 giờ dữ liệu). Sửa: giới hạn replay 100 tin/giây, ô đếm trùng chỉ 15 phút, dashboard làm mới 15 giây.
  Bài học: tải của *người xem* (dashboard) cũng là tải của hệ thống – phải tính vào ngân sách tài nguyên như job.

## 9. Chất lượng dữ liệu và kiểm thử

### 9.1. Cổng chất lượng trước gold (2026-10-23)

- **Vấn đề:** dbt test kiểm gold, nhưng dữ liệu silver sai (mã tỉnh lạ, lương max < min) vẫn đi vào gold.
- **Giải pháp:** task GX `gx_validate_silver` với 15 kỳ vọng (khóa, danh mục, khoảng lương, mã tỉnh, độ phủ địa điểm ≥ 90%,
  lương ≥ 50%); hỏng thì dbt không chạy. Lần chạy đầu: 15/15 đạt, 1,55% tin thiếu địa điểm, 28,55% thiếu lương.
- **Điều rút ra:** kiểm tra theo tầng (GX ở silver, dbt test ở gold, pytest cho mã); ngưỡng độ phủ đặt theo số đo thật.

### 9.2. Kiểm thử không cần cụm

- **Giải pháp:** GitHub Actions chạy pre-commit, pytest, `dbt parse` mỗi lần push (`.github/workflows/ci.yml`, từ
  12/2026); pytest với Spark local cho mọi job (kể cả watermark trên luồng file thật); script shell kiểm thử bằng
  `kubectl` giả; DAG kiểm tra bằng `DagBag` của Airflow 3.3.2; giá trị Helm kiểm tra bằng `values.schema.json` của chart.
- **Điều rút ra:** phần lớn lỗi bắt được trước khi chạm cụm; phần còn lại (múi giờ, kiểu dữ liệu thật, bộ nhớ) chỉ lộ
  trên cụm – cần cả hai.

### 9.3. Test dbt chặn dòng trùng từ mô hình của nhóm khác (2026-11-29, `1be265f`)

- **Vấn đề:** lượt DAG đầu với dữ liệu crawl thật đỏ ở `dbt_build_gold`: `silver.review_aspects` có 1.085 dòng trùng khóa.
  Thí nghiệm F2 gửi lại mỗi review hai lần; bronze là log nên giữ cả hai; `absa-scorer` 0.1.1 chấm mọi message.
- **Đã thử:** (1) hạ test xuống `warn` để gold chạy tiếp – loại ngay: gold sẽ đếm mỗi review hai lần; (2) bảng review đã
  làm sạch ở silver cho absa đọc – đúng hướng nhưng cần contract mới.
- **Giải pháp:** báo WM qua issue #5 kèm nguyên nhân và cách sửa; WM ra `absa-scorer 0.1.2` chỉ chấm bản crawl mới nhất
  của mỗi review. Lượt sau: 288 message → 144 review → 1.085 dòng, 0 dòng trùng, 11/11 task xanh.
- **Điều rút ra:** test khóa (`unique_combination`) trên bảng nguồn của nhóm khác là hợp đồng được thực thi; đặt nó ở
  ranh giới giữa hai nhóm, trước tầng gold.

### 9.4. Chạy lại một nguồn đã xóa kết quả của nguồn khác (2026-12-08, `a4b3b21`)

- **Vấn đề:** chạy `enrich_jobs --sources tinix` (không `--changed-since`) để tính kỹ năng cho Tinix. Chế độ "toàn bộ"
  ghi bằng `overwrite(True)` – thay cả bảng, nên kỹ năng và đãi ngộ của VietJobs, TopCV, ITviec bị xóa.
- **Đã thử:** (a) chạy lại không `--sources` – sửa được dữ liệu nhưng lỗi còn đó; (b) overwrite theo điều kiện cột
  `source` – bảng kỹ năng không có cột nguồn.
- **Giải pháp:** chỉ thay cả bảng khi không có `--changed-since` VÀ không có `--sources`; còn lại xóa đúng các
  `job_uid` vừa xử lý rồi ghi thêm. Kiểm thử chế độ ghi; chạy lại toàn bộ để khôi phục.
- **Điều rút ra:** tham số lọc đầu vào phải giới hạn cả phạm vi ghi; kiểm thử các tổ hợp tham số, không chỉ từng
  tham số riêng.

### 9.5. Áp luật bỏ trùng của nhóm khác: kiểm bằng bản sao luật gốc (2026-12-11)

- **Vấn đề:** báo cáo WM đếm Tinix sau bỏ trùng (606.878 → 451.940 tin), gold của BD đếm cả tin trùng – hai báo cáo
  lệch số. WM chạy luật bằng pandas trên một máy; BD cần chạy cùng luật trên Spark mà không tự đặt luật (ADR 0001 D5).
- **Đã thử:** (a) chỉ ghi chú "so theo tỉ lệ" – số tuyệt đối vẫn lệch; (b) viết lại luật bằng hàm Spark có sẵn – dễ
  lệch chuẩn hóa văn bản (NFC, khoảng trắng) so với WM; (c) gọi hàm `nfc`/`low` của WM trong mapInPandas, chỉ băm khóa
  đi qua shuffle, phần nhóm bằng Window.
- **Giải pháp:** (c) – `spark-jobs/dedup_jobs.py`; kiểm thử so tập tin đại diện với bản sao nguyên văn bước 2–3 của
  `tinix/clean.py` trên các ca biên. Kiểm thử bắt được hai lỗi trước khi lên cụm: pandas 3 đổi `None` thành `NaN` →
  Spark nhận chuỗi "nan" và gộp mọi tin mô tả ngắn vào một nhóm; join một DataFrame với chính nó làm Spark gán nhầm cột
  cùng gốc → đổi sang cửa sổ theo `exact_rep`. Kết quả trên cụm (11/12, 4 phút 23 giây): 606.858 tin → bỏ trùng y hệt
  63.811 (WM 63.808) → bỏ trùng mẫu 91.046 (WM 91.037) → **452.001 tin đại diện (WM 452.033, lệch 0,007 %)**.
- **Điều rút ra:** khi chạy lại luật của nhóm khác ở quy mô lớn, kiểm thử bằng chính luật gốc làm "đáp án"; ranh giới
  pandas ↔ Spark (kiểu thiếu giá trị, Arrow) là chỗ dễ sai lặng lẽ nhất.

## 10. Bảo mật và quản trị (truy cập, mã hóa, nhật ký, tuân thủ)

### 10.1. Bí mật không vào git

- **Giải pháp:** khóa S3, mật khẩu Postgres/MongoDB/Airflow/Grafana sinh ngẫu nhiên vào Secret của cụm hoặc `.env`
  (gitignore); pre-commit chặn `.env` và quét bằng gitleaks; Airflow Variables khai báo qua Helm values.
- **Rủi ro còn lại:** môi trường dev không bật xác thực Trino/Lakekeeper (chỉ mở qua port-forward); script in mật khẩu ra
  terminal – không chia sẻ ảnh chụp màn hình đó.
- **Điều rút ra:** tách "bí mật" khỏi "cấu hình" ngay từ đầu rẻ hơn nhiều so với làm sạch lịch sử git sau này.

### 10.2. Quyền tối thiểu

- **Giải pháp:** MongoDB user `joblens` chỉ `readWrite` trên database `joblens`; Kafka UI chế độ chỉ đọc (topic chỉ tạo
  bằng `KafkaTopic`); Airflow chỉ được tạo pod trong namespace `compute` (`deploy/airflow/rbac.yaml`).
- **Điều rút ra:** mỗi thành phần một quyền vừa đủ; giao diện quản trị dễ bị dùng để "sửa nhanh" ngoài manifest.

### 10.3. Giấy phép dữ liệu quyết định nơi lưu

- **Vấn đề:** dữ liệu chính Tinix theo CC BY-NC 4.0 (phi thương mại, không phân phối lại); VietJobs phải trích dẫn theo
  giấy phép của dataset.
- **Giải pháp:** file gốc chỉ nằm trong S3 của cụm (`s3://joblens/raw/…`), nạp bằng script upload; git chỉ có mã và
  fixtures; pre-commit chặn file dữ liệu; báo cáo ghi nguồn và giấy phép ([ADR 0002](../adr/0002-tinix-du-lieu-chinh.md)).
- **Điều rút ra:** giấy phép là ràng buộc kiến trúc – nó quyết định dữ liệu được ở đâu, ai đọc được, sản phẩm nào được
  công bố – nên ghi vào ADR ngay khi chọn nguồn dữ liệu.

### 10.4. Truy vết dòng dữ liệu tới tận message gốc

- **Giải pháp:** bronze giữ `kafka_topic, kafka_partition, kafka_offset` và payload nguyên trạng; message hỏng không bị
  bỏ im lặng mà vào `bronze.ingest_errors` kèm lý do; mỗi lần ghi Iceberg gắn khóa `<query id>:<batch id>` vào summary
  snapshot. Từ một dòng gold có thể lần ngược về silver (`job_uid`), bronze và đúng offset Kafka; lịch sử snapshot cho
  biết job nào ghi lúc nào và cho phép quay lại (bài học 11.4).
- **Điều rút ra:** truy vết (lineage) và nhật ký ghi rẻ nhất khi thiết kế vào cột và metadata từ tầng đầu tiên – cùng
  các cột đó phục vụ luôn kiểm thử exactly-once (đếm trùng theo partition/offset).

## 11. Chịu lỗi (phục hồi, nhân bản, sao lưu, khôi phục thảm họa)

### 11.1. Cụm k3d không lên sau khi tắt WSL (2026-10-20)

- **Vấn đề:** `kubectl` báo *connection reset by peer*. Log: `NodeIPs changed … 172.18.0.2 → 172.18.0.3` – node đổi IP,
  load balancer của k3d vẫn trỏ IP cũ.
- **Giải pháp:** `k3d cluster stop joblens && k3d cluster start joblens`; đưa vào mục sự cố của `docs/demo.md`.
- **Điều rút ra:** địa chỉ IP trong mạng Docker không ổn định qua lần khởi động – dùng tên dịch vụ, và có quy trình
  khởi động lại đã thử trước.

### 11.2. Task Airflow bị giết khi tắt scheduler (2026-10-23)

- **Vấn đề:** để giải phóng RAM, script tắt scheduler trong lúc task đang chạy → task bị đánh dấu lỗi, các task sau bị bỏ.
- **Giải pháp:** `demo-mode.sh streaming` tạm dừng DAG, đợi pod task kết thúc rồi mới tắt; DAG có `retries=1` (lượt chạy
  thủ công sau đó tự chạy lại `silver_job_postings` thành công).
- **Điều rút ra:** dừng hệ thống phải "êm" (drain) – dừng nhận việc mới, đợi việc đang làm xong.

### 11.3. Kafka khởi động lại nhiều lần sau khi tắt máy đột ngột (2026-10-22)

- **Vấn đề:** pod Kafka `CrashLoopBackOff` sau khi máy tắt không dừng cụm.
- **Giải pháp:** tự hồi phục sau vài phút (không xem log nguyên nhân – `<cần bổ sung nếu gặp lại>`); dữ liệu nằm trên
  volume nên không mất. Quy trình tắt máy: `k3d cluster stop joblens` trước.
- **Điều rút ra:** dịch vụ có trạng thái cần dừng đúng cách; một broker = không có nhân bản – chấp nhận ở môi trường dev,
  ghi rõ trong báo cáo.

### 11.4. Lỡ tay làm hỏng bảng: quay về bằng snapshot (2026-12-08, `<commit>`)

- **Vấn đề:** một lần chạy lỗi (dbt sai, lệnh DELETE nhầm) làm hỏng bảng gold đang phục vụ dashboard.
- **Đã thử:** (1) sao lưu bucket S3 định kỳ – tốn gấp đôi dung lượng, khôi phục chậm; (2) dựng lại bằng `dbt build` – đúng
  với bảng dbt, nhưng mất thời gian và không dùng được cho bảng tăng dần đã mất lịch sử.
- **Giải pháp:** dùng lịch sử snapshot của Iceberg: đọc lại dữ liệu cũ bằng `FOR VERSION AS OF`, quay bảng về snapshot
  trước lỗi bằng `rollback_to_snapshot` – chỉ đổi con trỏ metadata. Demo: `scripts/demo-time-travel.sh`. Kết quả
  (11/12/2026, `gold.mart_skill_demand_yearly`): 21.939 dòng → xóa nhầm 10.876 → time travel đọc đủ 21.939 →
  rollback về 21.939 trong 1,9 giây, không chép dữ liệu.
- **Điều rút ra:** định dạng bảng có snapshot cho "sao lưu" miễn phí trong cửa sổ giữ snapshot; vì vậy
  `expire_snapshots` (bảo trì) phải giữ đủ lâu để kịp phát hiện lỗi.

### 11.5. SeaweedFS khởi động lại giữa lúc nạp lớn (2026-12-08, `f894d65`)

- **Vấn đề:** lần nạp Tinix thứ hai hỏng sau 14 phút: SeaweedFS bị liveness probe khởi động lại, node có lúc
  NotReady. Lúc đó có nhiều driver nạp chạy song song và DAG Airflow chạy theo giờ.
- **Đã thử:** (a) nới liveness probe – che quá tải; (b) chỉ thử lại – lần sau quá tải tiếp.
- **Giải pháp:** client S3 thử lại tới 10 lần (`AwsStandardS3RetryStrategy`); tắt Airflow khi nạp lớn
  (`demo-mode.sh streaming`), xóa driver thừa, nạp từng năm một. 2022–2025 vào bronze đủ 560.131 tin, không trùng.
- **Điều rút ra:** trên một máy, các thành phần tranh cùng RAM/đĩa – lập lịch việc nặng tuần tự; thử lại phía client
  giúp qua lỗi tạm thời nhưng không thay được việc giảm tải.

### 11.6. Không dừng được node của driver streaming: PVC local-path giữ driver ở server (2026-12-16)

- **Vấn đề:** thử "mất node" (`test-exactly-once.sh … node`) hai lần đều dừng ở bước 3: driver `bronze_jobs` nằm ở
  `k3d-joblens-server-0`, dừng node này là mất API server. "Chạy lại để được xếp sang node khác" không có tác dụng.
- **Nguyên nhân:** checkpoint nằm trên PVC `spark-checkpoints` lớp `local-path`; PV có `nodeAffinity` gắn với node tạo
  ra nó (server-0), nên mọi pod mount PVC này đều bị xếp vào đó. Xóa PVC thì mất checkpoint → đọc lại Kafka từ đầu.
- **Giải pháp:** khi driver ở server, kịch bản dừng node chạy Kafka broker thay vào (mất nguồn dữ liệu 66 s): ĐẠT
  3.000/3.000, 0 trùng, driver tự chạy tiếp. Mất node chứa checkpoint vẫn chưa thử được – ghi là giới hạn.
- **Điều rút ra:** lưu trữ cục bộ của node quyết định chỗ chạy của pod. Checkpoint streaming nên ở bộ nhớ dùng chung
  (S3/HDFS, hoặc PVC nhân bản) thì driver mới chuyển được sang node khác khi mất máy.
