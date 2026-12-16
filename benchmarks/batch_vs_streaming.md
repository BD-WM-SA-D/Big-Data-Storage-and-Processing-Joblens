# Batch vs streaming – bảng số liệu

Thí nghiệm bắt buộc theo `joblens/docs/project-plan/03` (mục "Batch vs streaming"). Số liệu dùng cho
ADR [`docs/adr/0001-lambda-vs-kappa.md`](../docs/adr/0001-lambda-vs-kappa.md) và báo cáo Big Data.

> Chỉ ghi số đo thật do `scripts/benchmark-batch-vs-streaming.sh` in ra – không làm tròn lại, không sửa tay.
> Mỗi lần đo thêm một khối "Lần đo", kèm commit, cấu hình máy và dòng tương ứng trong `deploy/compat.md`.

## Cách đo

```bash
bash scripts/benchmark-batch-vs-streaming.sh 5000 100 "10 seconds"
```

- **Dữ liệu:** N tin đầu tiên của VietJobs, giống nhau ở hai đường.
- **A – batch:** `vietjobs.py --sink bronze` (một job Spark đọc CSV từ S3, ghi một lần vào `bronze.jobs_raw`).
- **B – streaming:** producer gửi N tin vào `jobs.raw.vietjobs.v1` với RATE tin/giây → `bronze_jobs`
  (Structured Streaming, micro-batch TRIGGER) → `bronze.jobs_raw`.
- **Độ trễ đầu-cuối:** `"$file_modified_time"` của file Parquet chứa dòng − `crawl_ts` của dòng. Với A, mọi dòng có
  cùng `crawl_ts` (lúc job bắt đầu) nên p50 ≈ p95 ≈ thời gian chạy job. Ở chế độ chạy thật, đường A còn phải chờ
  tới lượt lịch (ví dụ mỗi giờ) – độ trễ trung bình thực tế ≈ chu kỳ/2 + thời gian job, tối đa ≈ chu kỳ + thời gian job.
- **Chi phí:** cộng dồn `kubectl top` các pod Spark, lấy mẫu 5 giây (metrics-server cập nhật ~15 giây/lần) → chỉ là
  ước lượng thô, dùng để so sánh hai đường với nhau trên cùng máy.
- Airflow tạm dừng trong lúc đo để task bảo trì không gộp file giữa chừng.

## Lần đo

### Lần 1 – 2026-10-23 (giờ VN)

- Commit: `b67fd01` (A), `6e86d04` (B) – `spark-jobs/` giống nhau · Profile: `full` · Máy: `<CPU>`, 16 GB RAM, WSL `memory=12GB` (12 luồng) · Spark: cluster mode, 1 executor (1 GB)
- Tham số: N=5000, RATE=100 tin/giây, TRIGGER=10 seconds
- Đường A chạy lúc 00:27–00:35, đường B lúc 00:56–01:04 (lần chạy B dùng lại A bằng `REUSE_A`).

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 122.0 | 122.0 | 122.0 | 41.0 | – | – | – | 468 |
| B – streaming | 5000 | 5000 | 2 | 46.2 | 60.6 | 62.7 | 69.3 | 100 | 0.0714 | 1392 | – |

- Độ đúng: 0 source_job_id chỉ có ở một đường (kỳ vọng 0).
- Streaming khi không tải: RAM đỉnh 1377 MiB, 0.0222 GB-giờ trong 60 giây.
- Nhận xét:
  - Hai đường cho cùng tập khóa (độ đúng 0).
  - B: trễ p95 60,6 giây – đạt chỉ tiêu streaming bronze ≤ 2 phút (`joblens/docs/project-plan/03`, mục Metrics).
  - A: trễ 122 giây là thời gian từ lúc job đọc dữ liệu tới lúc ghi file. Chạy theo lịch mỗi giờ thì độ trễ thực tế
    còn cộng thêm thời gian chờ tới lượt (trung bình ~30 phút, tối đa ~60 phút).
  - B chỉ sinh 2 file trong ~50 giây gửi dữ liệu với trigger 10 giây, nghĩa là mỗi micro-batch có dữ liệu chạy lâu
    hơn 10 giây. Lần sau xem *Batch Duration* trên Spark UI (tab Structured Streaming) để có số đo cụ thể.
  - Thông lượng hai đường không so sánh trực tiếp được: B bị giới hạn bởi RATE 100 tin/giây; A bị chi phối bởi chi
    phí khởi động job với N nhỏ.
  - "Thời gian job" 468 giây của A gồm cả bước nạp image vào k3d (`k3d image import`, vài phút) – không dùng để so sánh.
  - Chi phí (CPU-giây, GB-giờ, RAM) của A chưa có: vòng lấy mẫu bị lỗi ở lần chạy A (đã sửa ở commit 8e8e173).
    Cần một lần đo đầy đủ không dùng `REUSE_A`.
  - B giữ ~1,4 GB RAM thường trực kể cả khi không có dữ liệu – chi phí cố định của đường streaming.

### Lần 2 – 2026-11-04 (giờ VN), hai trigger

- Commit: `27c2f3a` · Profile: `full` · Máy: `<CPU>`, 16 GB RAM, WSL `memory=12GB` · Spark: cluster mode, 1 executor
  (pod `…-driver` + `…-exec-1`) · Không dùng `REUSE_A`: mỗi lượt chạy đủ cả A và B, có số đo chi phí cả hai đường.
- Tham số: N=5000, RATE=100 tin/giây; lượt (a) TRIGGER=10 seconds (kết thúc 14:43:14Z), lượt (b) TRIGGER=1 minute
  (kết thúc 14:52:13Z). Log và mẫu đo: `/tmp/joblens-bench-URVV`, `/tmp/joblens-bench-F2gM` trên máy chạy.

**(a) TRIGGER = 10 seconds**

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 29.0 | 29.0 | 29.0 | 172.4 | 18 | 0.0031 | 768 | 130 |
| B – streaming | 5000 | 5000 | 5 | 9.8 | 18.4 | 20.5 | 93.4 | 37 | 0.0427 | 1597 | – |

- Độ đúng: 0. Streaming khi không tải: RAM đỉnh 1600 MiB, 0.0259 GB-giờ trong 60 giây.

**(b) TRIGGER = 1 minute**

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 24.0 | 24.0 | 24.0 | 208.3 | 9 | 0.0019 | 697 | 124 |
| B – streaming | 5000 | 5000 | 2 | 39.0 | 61.4 | 63.5 | 57.8 | 23 | 0.0489 | 1488 | – |

- Độ đúng: 0. Streaming khi không tải: RAM đỉnh 1525 MiB, 0.0245 GB-giờ trong 60 giây.

**Nhận xét**
- Cả hai lượt: hai đường cho cùng tập khóa (độ đúng 0); B đạt chỉ tiêu độ tươi bronze ≤ 2 phút (p95 18,4 s và 61,4 s).
- **Đánh đổi trigger:** 10 s → 1 phút: số file của 5.000 tin 5 → 2 (−60%), CPU-giây 37 → 23, nhưng trễ p95 18,4 → 61,4 s.
  Trigger ngắn cho độ tươi tốt hơn và trả giá bằng file nhỏ hơn, nhiều hơn – việc `iceberg_maintenance` gộp lại
  (13 → 8 file trên toàn bảng, `docs/thi-nghiem-spark.md` mục C).
- **A nhanh hơn số đo lần 1 nhiều** (29 / 24 s so với 122 s): lần này image đã có sẵn trên node nên job chỉ còn đọc CSV và
  ghi. Trễ 29 s của A chỉ là thời gian xử lý một lượt; chạy theo lịch mỗi giờ thì độ trễ thực tế cộng thêm thời gian
  chờ tới lượt (trung bình ~30 phút, tối đa ~60 phút) – nên A không phải đối thủ của B về độ tươi.
- **B nhanh hơn lần 1** (p95 18,4 s so với 60,6 s ở cùng trigger 10 s): chưa xác định nguyên nhân – có thể do lần 1 cụm
  chạy nhiều thành phần hơn cùng lúc. Lần 3 (16/12, cùng trigger 10 s) cho p95 19–22 s ở 50–400 tin/giây → số của lần 2 là số ổn định; lần 1 là ngoại lệ.
- **Chi phí:** ở trigger 10 s, B tốn ~2× CPU-giây và ~14× GB-giờ của A cho cùng 5.000 tin, và giữ ~1,5–1,6 GB RAM
  thường trực kể cả khi không có dữ liệu – chi phí cố định của đường streaming.

### Lần 3 – 2026-12-16 (giờ VN), ba tốc độ gửi

- Commit: `2da0e18` · Profile: `full` · Máy: WSL 11 GiB, k3d 1 server + 2 agent · Dữ liệu và trigger như lần 2(a).
- Tham số: N=5000, TRIGGER=10 seconds; RATE = 50 / 200 / 400 tin/giây. Lượt 50 chạy đủ A và B (kết thúc 06:53:31Z,
  `/tmp/joblens-bench-oWqj`); lượt 200 (07:00:44Z, `…-6fMO`) và 400 (07:07:40Z, `…-5c4Y`) dùng lại A bằng `REUSE_A`
  nên dòng A giống nhau ở cả ba bảng.

**RATE = 50 tin/giây**

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 31.0 | 31.0 | 31.0 | 161.3 | 26 | 0.0042 | 529 | 151 |
| B – streaming | 5000 | 5000 | 10 | 10.1 | 22.2 | 24.2 | 45.8 | 67 | 0.0708 | 1634 | – |

- Độ đúng: 0. Streaming khi không tải: RAM đỉnh 1634 MiB, 0.0264 GB-giờ trong 60 giây.

**RATE = 200 tin/giây**

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 31.0 | 31.0 | 31.0 | 161.3 | 26 | 0.0042 | 529 | 151 |
| B – streaming | 5000 | 5000 | 3 | 14.5 | 21.2 | 21.8 | 159.3 | 34 | 0.0380 | 1607 | – |

- Độ đúng: 0. Streaming khi không tải: RAM đỉnh 1634 MiB, 0.0263 GB-giờ trong 60 giây.

**RATE = 400 tin/giây**

| Đường | Dòng | ID khác nhau | File mới | Trễ p50 (s) | Trễ p95 (s) | Trễ max (s) | Thông lượng (dòng/s) | CPU-giây | GB-giờ | RAM đỉnh (MiB) | Thời gian job (s) |
|---|---|---|---|---|---|---|---|---|---|---|---|
| A – batch | 5000 | 5000 | 1 | 31.0 | 31.0 | 31.0 | 161.3 | 26 | 0.0042 | 529 | 151 |
| B – streaming | 5000 | 5000 | 2 | 15.0 | 19.3 | 19.8 | 199.4 | 8 | 0.0272 | 1008 | – |

- Độ đúng: 0. Streaming khi không tải: RAM đỉnh 1560 MiB, 0.0244 GB-giờ trong 60 giây.

**Nhận xét**
- Cả ba tốc độ: độ đúng 0; trễ p95 của B giữ ở 19–22 s, khoảng hai chu kỳ trigger, **không tăng theo tốc độ** →
  tới 400 tin/giây `bronze_jobs` vẫn theo kịp, chưa thấy điểm bão hòa. Chỉ tiêu G5 (p95 < 60 s ở 200 tin/giây): 21,2 s.
- **Thông lượng của B không phải trần xử lý:** chỉ số = số dòng / (file cuối − sự kiện đầu). Ở 400 tin/giây, 5.000 tin
  gửi xong trong 12,5 s nhưng phải chờ tới micro-batch kế tiếp (trigger 10 s) mới ghi xong → ~25 s → 199 dòng/s. Với
  N nhỏ, chỉ số này bị chi phối bởi trigger; muốn đo trần cần N lớn hơn nhiều (ví dụ 50.000) – `<cần đo>`.
- **Số file giảm khi tốc độ tăng** (10 → 3 → 2): mỗi micro-batch có dữ liệu ghi một file; 5.000 tin ở 50 tin/giây trải
  trên ~100 s = 10 trigger. Luồng chậm sinh nhiều file nhỏ nhất – đúng trường hợp cần `iceberg_maintenance` gộp file.
- **Chi phí:** ở 50 tin/giây B tốn ~2,6× CPU-giây và ~17× GB-giờ của A cho cùng 5.000 tin, và luôn giữ ~1,6 GB RAM
  khi không tải. Số CPU-giây và RAM đỉnh của lượt 400 (8 CPU-giây, 1.008 MiB – thấp hơn cả lúc không tải) không tin
  được: lượt chỉ ~25 s, mà metrics-server cập nhật ~15 s/lần nên chỉ có 1–2 mẫu. Không so sánh chi phí giữa các tốc độ.
- **A ổn định so với lần 2** (31 s so với 29 s) – trễ của A là thời gian một lượt job, chưa cộng thời gian chờ lịch.

## Gợi ý các lần đo tiếp

| Lần | Thay đổi | Câu hỏi |
|---|---|---|
| 2 | TRIGGER = "1 minute" | Trigger dài hơn → ít file hơn bao nhiêu, trễ tăng bao nhiêu? – **đã đo (Lần 2b)** |
| 3 | RATE = 500 | Streaming có theo kịp không (trễ p95 có tăng dần)? – **đã đo tới 400 (Lần 3): p95 19–22 s, không tăng** |
| 5 | N = 50.000, RATE = 400 | Thông lượng trần của `bronze_jobs` khi trigger không còn chi phối chỉ số – `<cần đo>` |
| 4 | Sau `iceberg_maintenance` | Số file của B giảm còn bao nhiêu? – **đã đo 2026-11-04 (toàn bảng bronze): 13 → 8 file, 2.609 → 4.226 KB/file, số dòng không đổi** ([`../docs/thi-nghiem-spark.md`](../docs/thi-nghiem-spark.md) mục C) |
