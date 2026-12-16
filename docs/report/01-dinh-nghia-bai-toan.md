# 1. Định nghĩa bài toán

Bản nháp mục 1 của báo cáo IT4931 (yêu cầu: bài toán đã chọn, vì sao phù hợp với dữ liệu lớn, phạm vi và giới hạn –
[`../yeu-cau-mon-hoc.md`](../yeu-cau-mon-hoc.md)). Mọi số liệu lấy từ lần chạy ghi trong
[`../../deploy/compat.md`](../../deploy/compat.md) ngày 11/12/2026 và [`../thi-nghiem-tinix.md`](../thi-nghiem-tinix.md);
số do nhóm Web Mining đo được ghi rõ nguồn. Chỗ `<…>` là còn thiếu – không điền số ước.

## 1.1. Bài toán

**JobLens** là nền tảng dữ liệu cho thị trường tuyển dụng Việt Nam. Câu hỏi nghiệp vụ mà nền tảng phải trả lời được,
lặp lại theo thời gian:

- Mặt bằng lương theo tỉnh/thành, cấp bậc và nhóm nghề – và thay đổi ra sao qua các năm.
- Kỹ năng nào được yêu cầu nhiều, kỹ năng nào tăng/giảm có ý nghĩa thống kê từ năm này sang năm khác.
- Nhà tuyển dụng hứa những nhóm đãi ngộ nào (bảo hiểm, thưởng, đào tạo…) và khác nhau thế nào giữa các năm.
- Lượng tin mới theo thời gian, gần thời gian thực khi tin vừa đăng.

Câu hỏi môn học quan tâm không phải bản thân các con số thị trường (phần phân tích văn bản thuộc môn Web Mining), mà
là: **dữ liệu được di chuyển, lưu trữ và xử lý ở quy mô lớn như thế nào, và vì sao chọn như vậy.** Vì thế bài toán
của báo cáo này là xây và vận hành đường dữ liệu đầu-cuối:

```
thu thập (lô + luồng) → lưu thô bất biến → chuẩn hóa, bỏ trùng, làm giàu → kiểm tra chất lượng → bảng phân tích → truy vấn, dashboard
```

với các yêu cầu phi chức năng: nạp được cả lịch sử lẫn tin mới bằng **một** đường xử lý; không mất và không nhân đôi
dữ liệu khi một thành phần sập; tính lại được khi quy tắc thay đổi; dữ liệu sai bị chặn trước khi được công bố.

## 1.2. Dữ liệu

| Nguồn | Khối lượng | Vai trò |
|---|---|---|
| **Tinix** – *Vietnamese Job Descriptions* (Hugging Face, CC BY-NC 4.0, đi kèm Le et al., CareerPathKG, EACL 2026 Industry Track) | 606.878 tin, 2022–2026; một file parquet 280 MB (nén), 122 row group | Dữ liệu chính từ 06/12/2026 ([ADR 0002](../adr/0002-tinix-du-lieu-chinh.md)) |
| VietJobs (Pham Dinh et al., LREC 2026) | 48.092 tin | Dữ liệu trước Tinix; vẫn trong silver |
| Crawl thật TopCV, ITviec (do repo Web Mining thu, 28/11/2026) | 352 + 536 tin | Kiểm tra đường đi với dữ liệu crawl |
| Fixtures (`source = synthetic`) | 2.005 tin | Kiểm thử; bị loại khỏi mọi bảng phân tích |

Mỗi tin Tinix có 14 trường: tiêu đề, công ty, lương dạng chuỗi tự do, địa điểm tự do, ngành do nhà tuyển dụng chọn,
hình thức, cấp bậc, học vấn và ba khối văn bản dài – mô tả, yêu cầu, quyền lợi. Hai năm 2022–2025 đóng vai **dữ liệu
lịch sử** (nạp lô); năm 2026 (chưa trọn năm) đóng vai **tin mới đăng** (phát lại qua Kafka) – mô phỏng đúng tình huống
một nền tảng thật vừa có kho lịch sử vừa nhận tin liên tục.

## 1.3. Vì sao là bài toán dữ liệu lớn

Theo các chiều "V" thường dùng, kèm số đo của chính hệ thống này:

**Khối lượng (Volume).** 606.858 tin vào bronze (lô 560.131 + luồng 46.727), cộng các nguồn khác thành 611.116 tin ở
silver. 280 MB parquet nén là nhỏ so với dữ liệu công nghiệp; cái làm khối lượng thành vấn đề là **văn bản dài** và
**dữ liệu nở ra qua các tầng**: chuẩn hóa từng tin bằng Python, trích kỹ năng và đãi ngộ từng câu (462.717 dòng kỹ năng,
3.281.411 dòng đãi ngộ – bảng đãi ngộ đã gấp 5 lần số tin), ảnh chụp trạng thái mỗi ngày, lịch sử phiên bản. Bằng
chứng trực tiếp: các job chạy tốt với 48 nghìn tin VietJobs đều hỏng khi lên ~600 nghìn tin – executor Spark bị
`OOMKilled` (năm 2025: 160.382 tin), Trino vượt trần 600 MB/node và bị kill 33 lần, cache nguyên dòng văn bản làm
executor chết ([`../van-hanh-tinix.md`](../van-hanh-tinix.md) mục 2). Hệ thống phải chia việc (row group, nhóm
`job_uid`, phân vùng) và tính lại tăng dần mới chạy được trên một máy 11 GB RAM.

**Tốc độ (Velocity).** Tin mới đến liên tục; đường luồng nhận 46.727 tin năm 2026 ở 200 tin/giây qua Kafka. Độ tươi
bronze đo được: p95 18,4 giây (trigger 10 giây) đến 61,4 giây (trigger 1 phút) ở 100 tin/giây
([`../../benchmarks/batch_vs_streaming.md`](../../benchmarks/batch_vs_streaming.md)). Phần sau bronze chạy theo giờ:
một lần chạy thường 27 phút 58 giây (lần có 6.000 tin replay: 38 phút 12 giây), chạy lại toàn bộ 44 phút 37 giây.

**Đa dạng (Variety).** Cùng một thông tin được viết theo rất nhiều cách: lương ("10.000.000 - 15.000.000 VND",
"Thỏa thuận", "Up to $2000"), địa điểm (theo báo cáo WM, trường địa điểm của Tinix có 250.458 giá trị khác nhau –
từ "Hà Nội" tới địa chỉ đầy đủ "Tầng 5, … - Quận 1 - TP. Hồ Chí Minh"), cấp bậc (73 giá trị theo WM), ngành (4.358
giá trị theo WM). Năm nguồn với lược đồ khác nhau được đưa về một message chung `job_posting.v1` và một bảng silver.

**Độ tin cậy (Veracity).** Dữ liệu bẩn theo nhiều kiểu, mỗi kiểu cần một cơ chế:
- **Trùng lặp lớn:** bỏ trùng theo luật của WM, 606.858 tin chỉ còn **452.001 tin đại diện** – gần 1/4 là bản trùng
  hoặc tin đăng lại. Không bỏ trùng thì mọi tỉ lệ kỹ năng/đãi ngộ bị lệch về các công ty đăng lại nhiều.
- **Trường thiếu hoặc sai định dạng:** cổng chất lượng GX lần đầu báo 15,43 % tin không có tỉnh (ngưỡng ≤ 10 %); điều
  tra cho thấy lỗi nằm ở bộ chuẩn hóa không đọc được địa chỉ đầy đủ chứ không phải dữ liệu thiếu – sửa code, Tinix có
  tỉnh 83,3 % → 95,6 %.
- **Dữ liệu cá nhân:** theo WM, 11.169 tin có số điện thoại hoặc email trong văn bản – che khi nạp, trước khi lưu.

**Giá trị (Value).** Bảng gold trả lời được các câu ở 1.1, ví dụ năm 2025 trên 109.012 tin Tinix đại diện: Excel
14,5 % số tin (tăng có ý nghĩa so với 2024), tin học văn phòng 11,4 %, AutoCAD 5,9 %, phân tích dữ liệu 2,3 %, Canva
1,4 %, CapCut 1,2 % – kèm khoảng tin cậy Wilson để không đọc nhầm dao động ngẫu nhiên thành xu hướng.

## 1.4. Phạm vi

**Trong phạm vi (repo này):**
- Hạ tầng trên Kubernetes (k3d): Kafka (Strimzi), lưu trữ S3 (SeaweedFS) + Iceberg (Lakekeeper REST catalog), Spark,
  Airflow, Trino, MongoDB, Grafana, Prometheus – khai báo toàn bộ trong `deploy/`.
- Hai đường nạp vào cùng bronze (lô cho lịch sử, luồng cho tin mới) và một mã xử lý sau bronze – Kappa cho đường nạp.
- Chuẩn hóa lương, địa điểm (34 tỉnh sau sáp nhập 2025), kinh nghiệm, cấp bậc từ trường có sẵn.
- Chạy **ở quy mô lớn** các thư viện/luật của Web Mining (bỏ trùng, từ điển kỹ năng, luật đãi ngộ) ở commit ghim –
  phần thuật toán thuộc WM, phần phân tán, lưu trữ và vận hành thuộc repo này.
- Kiểm tra chất lượng (GX trên silver, dbt test trên gold), bảng phân tích gold, phân tích Spark (MLlib, window,
  pivot, join), streaming có trạng thái vào MongoDB.
- Chịu lỗi: exactly-once cho đường luồng, time travel/rollback bằng snapshot Iceberg.

**Ngoài phạm vi (thuộc repo khác của đồ án):**
- Thu thập web (crawler), bỏ trùng gần đúng, mô hình trích kỹ năng PhoBERT, phân loại ngành, gợi ý việc làm → môn Web
  Mining (`Web-mining-joblens`).
- API và giao diện người dùng, đặc tả use case → môn Phân tích thiết kế hệ thống (`PTTKHT-joblens`).
- Schema message và contract bảng dùng chung → repo `joblens`.

## 1.5. Giới hạn

- **Một máy:** cụm k3d 3 node chạy trên WSL 11 GiB RAM, chung một ổ đĩa. "Phân tán" ở đây là phân tán về cách chia
  việc (partition, executor, pod), không phải về phần cứng; một broker Kafka, một coordinator Trino, một bản sao mỗi
  dịch vụ – không có dự phòng phần cứng. Nhiều quyết định cấu hình (DAG chạy tuần tự, bộ nhớ executor, lấy mẫu mô hình)
  là để vừa máy này, ghi rõ để thay đổi khi lên cụm thật.
- **Dữ liệu tĩnh đóng vai luồng:** tin 2026 được phát lại từ file, không phải tin đăng thật theo thời gian thực; thời
  điểm nạp của đường luồng là lúc phát lại. Năm chỉ có độ phân giải **năm** (Tinix không có ngày đăng) – các bảng theo
  tháng/tuần chỉ có nghĩa với VietJobs và dữ liệu crawl.
- **Một nguồn chính:** xu hướng phản ánh tin đăng trên Tinix, không chắc đại diện cho cả thị trường; bảng gold theo năm
  chỉ đếm Tinix để có chuỗi 2022–2026 nhất quán.
- **Chất lượng làm giàu do WM quyết định:** từ điển kỹ năng phủ 35 % số tin Tinix (thiên về ngành IT); BD chạy lại đúng
  thư viện của WM, không tự sửa luật.
- **Giấy phép:** Tinix CC BY-NC 4.0 – chỉ dùng phi thương mại, không phân phối lại dữ liệu (không đưa vào git).

**Giới hạn của các thử nghiệm** (tình trạng 2026-12-16; cập nhật nếu chạy thêm trước khi nộp):

- **Chịu lỗi mới thử một phần:** đã thử giết driver, sập giữa commit và checkpoint, và tắt node chạy Kafka broker 66 s
  (đều 3.000/3.000, 0 trùng). Chưa thử mất node chứa checkpoint: PVC `local-path` gắn cứng với node điều khiển nên
  driver luôn chạy ở đó (bài học 11.6). Chưa có Kafka 3 broker, MongoDB replica set để thử hỏng một bản sao.
- **Chưa đo mở rộng ngang:** 2 executor không vừa máy 11 GiB; các job đo tháng 12 chạy Spark local mode (bài học 8.3).
  Trần thông lượng của `bronze_jobs` cũng chưa đo – tới 400 tin/giây vẫn theo kịp (bài học 8.4).
- **Chi phí là ước lượng thô:** CPU-giây, GB-giờ lấy từ `kubectl top` mỗi 5 giây (metrics-server ~15 giây/lần); lượt
  ngắn chỉ có vài mẫu.
- **Giám sát chưa có kênh báo:** luật cảnh báo Prometheus đã kích hoạt đúng (ví dụ `KafkaDataNotConsumed`) nhưng chưa có
  Alertmanager gửi đi; chưa có SLO p99,9.
- **Một số mục góp ý chưa làm:** phiên/phễu trên `events.user.v1`, replay Kappa vào nhánh Iceberg, tỷ giá theo ngày.
- **Dữ liệu crawl thật nhỏ:** thí nghiệm F (28–29/11) cho 888 tin + 144 review crawl thật (TopCV, ITviec) đi qua toàn bộ
  đường ống với image mô hình thật của WM – đạt F1, F2, F3, F5, F7. Nhưng cỡ dữ liệu quá nhỏ để đo hiệu năng, lịch sử
  thật gần như không có tin đổi (F4), và kết quả kỹ năng, đãi ngộ chưa có số WM chạy cùng file để đối chiếu (F6). Mọi
  số đo quy mô lớn dùng Tinix.
