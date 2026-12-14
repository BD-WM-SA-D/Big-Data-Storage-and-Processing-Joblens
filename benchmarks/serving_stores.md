# Kho phục vụ: đọc kết quả tính sẵn (MongoDB) so với tính lại từ Iceberg – kết quả

Số liệu do `scripts/bench-serving.sh` in ra (cách làm: [`../docs/thi-nghiem-tinix.md`](../docs/thi-nghiem-tinix.md)
G11). Chép nguyên văn; chưa chạy thì để `<cần đo>`.

## Lần 1 – 2026-12-14 ~17:40 (giờ VN)

- Mã: `492a0eb`; cụm k3d một máy (WSL 11 GiB), Airflow tạm dừng. 3 lần làm nóng + 20 lần đo mỗi đường đọc.
- MongoDB đo trong `mongosh` ngay trong pod (không tính khởi động shell); Trino lấy thời gian `created → end` từ
  `system.runtime.queries` (xếp hàng + phân tích + lập kế hoạch + chạy), không tính khởi động CLI.
- Dữ liệu: `province_windows` 173 document (54 trong cửa sổ 6 giờ từ 2026-11-04 08:15 UTC – dữ liệu luồng cũ của
  VietJobs), `analytics_salary_by_province` 34 document; `silver.job_postings` ~657 nghìn tin.

| Câu hỏi (ô dashboard) | Đường đọc | Số lần đo | p50 (ms) | p95 (ms) | max (ms) |
|---|---|---|---|---|---|
| Tin mới theo tỉnh, cửa sổ 5 phút, 6 giờ | MongoDB trực tiếp | 20 | 2.6 | 9.3 | 59.9 |
| | Trino → connector MongoDB (đường Grafana) | 20 | 200.0 | 751.0 | 751.0 |
| | Trino → tính lại từ `silver.job_postings` | 20 | 4726.0 | 7837.0 | 7837.0 |
| Top 10 tỉnh theo số tin, lương trung vị | MongoDB trực tiếp | 20 | 4.6 | 99.2 | 99.6 |
| | Trino → connector MongoDB | 20 | 179.0 | 499.0 | 499.0 |
| | Trino → tính lại từ `silver.job_postings` | 20 | 5645.0 | 8541.0 | 8541.0 |

**Nhận xét**
- Đọc kết quả đã tính sẵn trong MongoDB nhanh hơn tính lại từ silver lúc truy vấn khoảng **1.800 lần** (cửa sổ:
  2,6 ms so với 4.726 ms; lương: 4,6 ms so với 5.645 ms, trung vị). Đó là lý do job streaming và `spark_analytics`
  ghi kết quả ra MongoDB thay vì để dashboard tự tính từ Iceberg.
- Đường Grafana thật (Trino qua connector MongoDB) mất ~0,2 s: phần lớn là chi phí lập kế hoạch và điều phối của
  Trino, không phải MongoDB. Vẫn nhanh hơn tính lại ~24–31 lần và đủ cho dashboard làm mới 5 giây.
- Tính lại từ silver còn **kém tươi** hơn: silver do batch theo giờ cập nhật, còn `province_windows` do job luồng
  ghi mỗi micro-batch. Con số 4,7 s là cận dưới chi phí; tính từ bronze (phải tách JSON) còn chậm hơn.
- Với Trino, p95 = max vì `approx_percentile` trên 20 giá trị; đuôi chậm (751 ms, 8,5 s) là lần đo có GC hoặc cụm
  bận. Giới hạn: một lần đo trên cụm một máy; dữ liệu `province_windows` nhỏ (173 document) – chưa đo khi collection
  lớn (cần index `window_start` đã có sẵn).
