# Chạy demo cuối kỳ – từng bước trên màn hình

Tài liệu dùng **trong buổi demo**: gõ lệnh gì, chỉ vào ô nào, nói câu gì. Yêu cầu môn học ↔ bằng chứng:
[`yeu-cau-mon-hoc.md`](yeu-cau-mon-hoc.md). Thành viên khác tự chạy (chuẩn bị máy, bảng lệnh, sự cố): [`huong-dan-chay-demo-cho-nhom.md`](huong-dan-chay-demo-cho-nhom.md).
(Bản cho checkpoint 26/10 – dashboard `joblens-demo`, dữ liệu VietJobs – nằm trong lịch sử git của file này.)

> **Chỉ nói số đọc trên màn hình hôm đó** (quy tắc repo: không bịa số đo). Số trong ngoặc là của các lần chạy
> 14–16/12 để biết giá trị cỡ nào là bình thường.

Hai dashboard Grafana làm "màn hình chính":

| Dashboard | Địa chỉ | Dùng để |
|---|---|---|
| **JobLens – Live** | http://localhost:3000/d/joblens-live | Lúc giảng viên yêu cầu bật luồng: đường ống Kafka → Spark → Iceberg / MongoDB / cảnh báo, ô xám chuyển màu khi dữ liệu chạy qua; tin thật và cảnh báo thật hiện ra |
| **JobLens – Course requirements** | http://localhost:3000/d/joblens-yeu-cau (trang chủ Grafana) | Đi lần lượt 7 nhóm yêu cầu; ô số đọc trực tiếp Iceberg/MongoDB/Prometheus, ô chữ ghi số đo đã chốt trong `benchmarks/` |

Chữ trên hai dashboard viết bằng tiếng Anh (theo yêu cầu của nhóm cho buổi trình bày); tài liệu này vẫn tiếng Việt.

Quy ước: **T1–T3** = tab Ubuntu trong Windows Terminal; mỗi tab mới chạy trước
`cd ~/joblens/Big-Data-Storage-and-Processing-joblens`. ✅ = dấu hiệu đúng. Không chiếu mật khẩu lên màn hình.

| Phần | Nội dung | Phút |
|---|---|---|
| A | Chuẩn bị trước giờ demo (không trình bày) | −30 → 0 |
| 1 | Bài toán + kiến trúc | 0–2 |
| 2 | **Bật luồng** (giảng viên yêu cầu) – đọc dashboard Live | 2–6 |
| 3 | Người xem tự đặt cảnh báo việc làm | 6–8 |
| 4 | Tăng tốc độ gửi | 8–9 |
| 5 | Giết job giữa chừng – exactly-once | 9–11 |
| 6 | Đi qua dashboard Course requirements | 11–14 |
| 7 | Tắt luồng, hỏi đáp | 14–15 |

---

## A. Chuẩn bị (30 phút trước giờ demo)

1. **T1** – bật cụm:
   ```bash
   git pull
   k3d cluster start joblens
   ```
   Đợi 3–5 phút. `kubectl get pods -A | grep -v -E "Running|Completed"` ✅ chỉ còn dòng tiêu đề.
2. **T1** – mở giao diện, để nguyên tới hết buổi:
   ```bash
   bash scripts/demo-ui.sh
   ```
3. **T2** – tạm dừng Airflow (streaming và DAG không chạy cùng lúc trên máy 11 GB), build image, gửi 5 đăng ký cảnh
   báo mẫu:
   ```bash
   bash scripts/demo-live.sh prepare
   ```
   ✅ `Đã gửi 5 đăng ký` và `Sẵn sàng`.
4. **Chạy thử 2 phút** (lần đầu sau khi khởi động cụm, Trino và Spark chậm): `bash scripts/demo-live.sh start`, mở
   dashboard Live, thấy các ô ①–⑤ chuyển màu, rồi `bash scripts/demo-live.sh stop`. Đợi 1 phút cho pod tắt hẳn
   (`bash scripts/demo-live.sh status` ✅ dòng `stream_demo` trống).
5. Tab trình duyệt theo thứ tự: (1) sơ đồ kiến trúc `docs/kien-truc.md` trên GitHub, (2) **JobLens – Live** đặt
   **Last 15 minutes**, (3) **JobLens – Course requirements**, (4) Kafka UI http://localhost:8081, (5) Airflow
   http://localhost:8082 (đã đăng nhập). Ẩn menu Grafana khi chiếu: thêm `?kiosk` vào cuối địa chỉ (Esc để thoát).
6. Phóng to chữ terminal và trình duyệt (`Ctrl` + `+`). Có sẵn video dự phòng.

---

## 1. Bài toán + kiến trúc (phút 0–2) – tab 1

> "JobLens phân tích thị trường tuyển dụng Việt Nam: ~607 nghìn tin Tinix 2022–2026 mọi ngành. Tin đi vào Kafka,
> Spark Structured Streaming ghi xuống Iceberg trên S3 (SeaweedFS) – kiến trúc Kappa cho đường nạp; silver/gold chạy
> lô theo giờ bằng Airflow + Spark MERGE + dbt; kết quả phục vụ qua Trino và MongoDB; tất cả chạy trên Kubernetes."

---

## 2. Bật luồng (phút 2–6) – T2 + tab Live

Khi giảng viên yêu cầu:

```bash
bash scripts/demo-live.sh start
```

✅ `stream_demo Running` (~2–3 phút gồm kiểm tra image), rồi `replay 50 tin/giây`. Trong lúc chờ, chỉ dashboard Live đang **xám** – chưa có
dữ liệu chạy qua.

Sau ~30 giây, đọc từ trái sang phải:

| Ô | Nói |
|---|---|
| ① Kafka (msg/s) | "Tin tuyển dụng 2026 được gửi vào topic `jobs.raw.tinix.v1`, ~50 tin/giây." |
| ② Spark Structured Streaming 3 / 3 queries | "Một ứng dụng Spark chạy ba truy vấn Structured Streaming song song trên cùng topic – mỗi truy vấn có checkpoint và trigger 10 giây riêng." |
| ③ Iceberg bronze – new rows | "Bronze lưu nguyên trạng, exactly-once: offset nằm trong checkpoint, mỗi batch ghi Iceberg đúng một lần." |
| ④ MongoDB – jobs in windows | "Đếm theo cửa sổ 5 phút × tỉnh, có watermark 10 phút cho tin trễ – state trong Spark, kết quả upsert MongoDB." |
| ⑤ Job alerts sent | "Ghép tin mới với đăng ký của người dùng – stream × bảng đăng ký (broadcast) – ra topic cho app gửi thông báo." |
| Kafka → bronze delay (avg) | Từ lúc tin vào Kafka tới lúc nằm trong bảng Iceberg (chỉ tiêu ≤ 2 phút; thường ~10–20 s) |
| Micro-batch time (bronze_jobs) | Thời gian xử lý một batch – nhỏ hơn nhiều so với chu kỳ 10 s nên luồng theo kịp |
| Duplicates in bronze | 0 – để dành cho phần 5 |

Rồi chỉ xuống: **biểu đồ** Kafka nhận và Spark đọc chạy sát nhau; **thanh theo tỉnh** TP.HCM, Hà Nội dẫn đầu;
bảng **Latest jobs landed in Iceberg bronze** – tin thật vừa vào bronze vài giây trước; bảng **Job alerts just sent** – đăng ký nào khớp tin nào, trễ bao
nhiêu giây.

Muốn cho xem chính message trong Kafka: tab Kafka UI → topic `jobs.raw.tinix.v1` → **Messages**.

---

## 3. Người xem tự đặt cảnh báo (phút 6–8) – T3

Hỏi giảng viên một từ khóa, một tỉnh, một mức lương (triệu/tháng), ví dụ "kế toán", "Đà Nẵng", 10:

```bash
bash scripts/demo-job-alerts.sh add "kế toán" "Đà Nẵng" 10
```

✅ `Đăng ký nguoi-xem-HHMMSS: từ khóa 'kế toán' · Thành phố Đà Nẵng · lương ≥ 10 triệu`. Bỏ điều kiện nào thì để
`""`. Sau 1–2 micro-batch, bảng **Job alerts just sent** có dòng `nguoi-xem-…` chữ cam, luôn nằm đầu bảng, với cột *matched on*.

> "Đăng ký nằm trên một topic Kafka compacted; job đọc lại nó mỗi micro-batch nên đăng ký mới có hiệu lực ngay, không
> phải khởi động lại. Mỗi cảnh báo có `match_id` cố định – gửi lặp sau sự cố thì app bỏ được."

Điều kiện hiếm (tỉnh nhỏ + lương cao) có thể không khớp tin nào trong vài phút – chọn lại điều kiện rộng hơn.

---

## 4. Tăng tốc độ gửi (phút 8–9) – T3

```bash
bash scripts/demo-live.sh rate 100
```

Sau ~1–2 phút (replay mới phải khởi động; ô ① tụt rồi mới lên): ô ① lên ~100 tin/s, đường Spark đọc lên theo; *Micro-batch time* tăng nhưng vẫn dưới chu kỳ
10 s. (Đo 16/12: trễ p95 của luồng 19–22 s ở 50, 200 và 400 tin/s – không tăng theo tốc độ.) Lần gửi mới bắt đầu lại
từ đầu danh sách tin 2026, nên bảng tin mới có thể lặp tiêu đề đã thấy.

---

## 5. Giết job giữa chừng – exactly-once (phút 9–11) – T3

```bash
bash scripts/demo-live.sh kill
```

Trên Live: ② về **0 / 3**, ③ ④ ⑤ ngừng tăng, nhưng ① vẫn có tin vào Kafka (tin dồn lại trong Kafka, không mất).
Đợi ~20 giây rồi:

```bash
bash scripts/demo-live.sh resume
```

✅ `stream_demo Running`. Sau ~30–60 giây ② về 3 / 3, ③ tăng vọt (cả ba truy vấn đọc phần dồn lại từ offset trong
checkpoint của mình) rồi về nhịp; **Duplicates in bronze vẫn 0**.

> "Thử trên cụm với 3.000 tin: giết driver, sập đúng sau lúc ghi Iceberg trước lúc ghi checkpoint, tắt cả node Kafka
> 66 giây – cả ba lần bronze nhận đủ 3.000, 0 trùng." (dashboard Course requirements, hàng ④)

---

## 6. Dashboard Course requirements (phút 11–14) – tab 3

Luồng vẫn chạy nền. Cuộn từ trên xuống, mỗi hàng một câu:

| Hàng | Chỉ vào | Nói |
|---|---|---|
| ① Công nghệ bắt buộc | 6 ô số + bảng | Spark, lưu trữ phân tán (Iceberg trên S3), Kafka, NoSQL (MongoDB), Kubernetes – số đọc trực tiếp |
| ② Lưu trữ | Lịch sử snapshot, số file | Mỗi lần ghi là một snapshot; compaction 13 → 8 file; rollback bảng gold trong 1,9 s |
| ③ Spark 1–4 | Trung vị vs trung bình cắt 10 %, pivot, bảng tối ưu, `plan_checks` | Window + UDF tổng hợp, pivot; join tối ưu 2,61 → 1,78 s; bucketing bỏ shuffle; kế hoạch thực thi có broadcast / sort-merge / pruning |
| ④ Streaming | Cửa sổ theo tỉnh, bảng exactly-once | watermark + state; 3 lần thử chịu lỗi 0 trùng; batch vs streaming |
| ⑤ Phân tích nâng cao | PageRank, cặp tỉnh | GraphFrames: thị trường là hình sao hai tâm TP.HCM – Hà Nội; MLlib ở bảng `spark_analytics` hàng ③ |
| ⑥ Kết quả bài toán | Tin theo tỉnh, lương theo cấp bậc, kỹ năng 2025 | Câu trả lời cho người tìm việc |
| ⑦ Chất lượng | Message cách ly, tỉ lệ xử lý đúng theo mức nhiễu | Message hỏng không bị bỏ im lặng; xử lý nhiễu (yêu cầu thêm của giảng viên) |

Còn giờ: Airflow (tab 5) → DAG `joblens_pipeline` → **Graph** – silver, GX, dbt, mô hình theo giờ. Hoặc time travel
trực tiếp ở T3: `bash scripts/demo-time-travel.sh` (xóa nhầm nửa bảng gold rồi rollback).

---

## 7. Tắt luồng, hỏi đáp (phút 14–15) – T2

```bash
bash scripts/demo-live.sh stop
```

| Câu hỏi | Trả lời |
|---|---|
| Vì sao Kappa, không Lambda? | Một mã nạp cho dữ liệu sống và lịch sử; silver/gold cần MERGE + dbt + GX nên chạy lô theo giờ. Đo: luồng p95 19–22 s, lô 31 s, hai đường cùng tập khóa – `docs/adr/0001-lambda-vs-kappa.md` |
| Vì sao không HDFS? | S3 API (SeaweedFS) nhẹ cho cụm một máy; Iceberg trên S3 có ACID, snapshot, schema evolution |
| Exactly-once thế nào? | Offset Kafka trong checkpoint + mỗi micro-batch ghi Iceberg một lần theo khóa `<query id>:<batch id>`; MongoDB upsert theo `_id`; cảnh báo có `match_id` cố định |
| Dữ liệu trễ? | Event time `crawl_ts` + watermark 10 phút ở truy vấn cửa sổ |
| Vì sao MongoDB? | Đọc kết quả tính sẵn p50 2,6–4,6 ms, so với 4,7–5,6 s khi tính lại từ silver qua Trino (`benchmarks/serving_stores.md`) |
| Dữ liệu lớn cỡ nào? | ~607 nghìn tin, ~2,6 triệu dòng lịch sử (snapshot); bronze phân vùng `days(ingest_ts), source`, silver `bucket(16, job_uid)` |
| Giới hạn? | Một máy (k3d), Kafka 1 broker, MongoDB 1 bản; chưa đo mở rộng ngang – báo cáo phần 1 mục giới hạn |

---

## B. Sau buổi demo

1. **T2:** `bash scripts/demo-mode.sh airflow` – bật lại Airflow, bỏ tạm dừng DAG.
2. Ghi một dòng vào `deploy/compat.md`: ngày, commit, số đọc được hôm đó, `kiểm tra: <người kiểm tra>`.
3. **T1:** Ctrl+C; `k3d cluster stop joblens`.

## Khi có sự cố giữa buổi

| Sự cố | Làm ngay |
|---|---|
| `demo-live.sh start` báo `KHÔNG LÊN` | `bash scripts/demo-live.sh stop`, đợi 1 phút, start lại; vẫn lỗi → xem log `~/.cache/joblens/demo-live-stream_demo.log`, chuyển sang video |
| Ô Grafana đỏ (⚠) | Di chuột đọc lỗi; thường do Trino vừa khởi động – F5 sau 30 giây; nói tiếp ô khác |
| Ô ④/⑤ báo bảng không tồn tại | Collection MongoDB chưa có trước lần chạy đầu – sau micro-batch đầu tiên tự hết |
| Máy chậm, hết RAM | `bash scripts/demo-live.sh status`; giảm tốc độ gửi: `bash scripts/demo-live.sh rate 50` |
| Mất kết nối localhost | T1: Ctrl+C rồi `bash scripts/demo-ui.sh` |
