# GraphFrames: đồ thị tuyển dụng chung giữa các tỉnh – kết quả

Số liệu do `spark-jobs/graph_provinces.py` in ra log và ghi MongoDB (`analytics_graph_provinces`,
`analytics_graph_cross_region`, `graph_runs`); cách làm: [`../docs/thi-nghiem-tinix.md`](../docs/thi-nghiem-tinix.md)
G13. Chép nguyên văn; chưa chạy thì để `<cần đo>`.

Đồ thị: đỉnh = 34 tỉnh/thành; cạnh = hai tỉnh có ≥ `min_shared` công ty cùng đăng tin ở cả hai (từ
`silver.job_postings`, bỏ tin synthetic). Mỗi cặp lưu hai chiều.

## Lần 1 – 2026-12-16 12:28 (giờ VN), `--min-shared 20`

- Mã: `4100326`; Spark local mode (`EXECUTORS=0`, driver 2 GB); GraphFrames 0.11.0. Cả job 55 giây.
- Tóm tắt: 34 đỉnh, 33 có nối, **385 cạnh** (vô hướng) trên tối đa 528 giữa 33 đỉnh → mật độ 0,73; 1 thành phần liên
  thông; label propagation ra 1 cộng đồng; không thuật toán nào lỗi.
- Thời gian từng thuật toán (s): degrees 0,68 · PageRank 9,07 · connected components 1,16 · label propagation 1,82 ·
  triangle count 11,89 · motif 0,46.
- Cột "Số tỉnh nối": log của lần này in `degrees` đếm cả hai chiều (64 cho TP.HCM); bảng dưới đã chia đôi. Mã sau
  lần này dùng `outDegrees`.

| # | Tỉnh | Vùng | Công ty | Số tỉnh nối | PageRank | Cộng đồng | Tam giác |
|---|---|---|---|---|---|---|---|
| 1 | Thành phố Hồ Chí Minh | south | 51220 | 32 | 1.5013 | 0 | 353 |
| 2 | Thành phố Hà Nội | north | 30372 | 32 | 1.5013 | 0 | 353 |
| 3 | Ninh Bình | north | 902 | 30 | 1.3056 | 0 | 351 |
| 4 | Đồng Nai | south | 2541 | 29 | 1.2299 | 0 | 349 |
| 5 | Thành phố Hải Phòng | north | 2018 | 29 | 1.2299 | 0 | 349 |
| 6 | Bắc Ninh | north | 1839 | 29 | 1.2299 | 0 | 349 |
| 7 | Hưng Yên | north | 1161 | 29 | 1.2299 | 0 | 349 |
| 8 | Phú Thọ | north | 983 | 29 | 1.2299 | 0 | 349 |
| 9 | Quảng Ninh | north | 445 | 29 | 1.2299 | 0 | 349 |
| 10 | Thái Nguyên | north | 317 | 28 | 1.1921 | 0 | 330 |
| 11 | Lâm Đồng | central | 804 | 28 | 1.1867 | 0 | 339 |
| 12 | Đắk Lắk | central | 568 | 28 | 1.1867 | 0 | 339 |
| 13 | Gia Lai | central | 591 | 27 | 1.1481 | 0 | 322 |
| 14 | Thành phố Đà Nẵng | central | 3447 | 27 | 1.146 | 0 | 326 |
| 15 | Tây Ninh | south | 1897 | 26 | 1.1128 | 0 | 300 |
| 16 | Nghệ An | central | 670 | 26 | 1.109 | 0 | 304 |
| 17 | Thanh Hóa | central | 573 | 26 | 1.1082 | 0 | 307 |
| 18 | Khánh Hòa | central | 807 | 26 | 1.108 | 0 | 308 |
| 19 | Thành phố Cần Thơ | south | 1270 | 26 | 1.1074 | 0 | 309 |
| 20 | Đồng Tháp | south | 509 | 25 | 1.0694 | 0 | 292 |
| 21 | Quảng Ngãi | central | 308 | 25 | 1.0694 | 0 | 292 |
| 22 | An Giang | south | 543 | 24 | 1.0324 | 0 | 271 |
| 23 | Vĩnh Long | south | 483 | 24 | 1.0316 | 0 | 273 |
| 24 | Quảng Trị | central | 170 | 23 | 0.9964 | 0 | 247 |
| 25 | Cà Mau | south | 179 | 23 | 0.9959 | 0 | 249 |
| 26 | Lào Cai | north | 157 | 20 | 0.8915 | 0 | 181 |
| 27 | Thành phố Huế | central | 328 | 20 | 0.8859 | 0 | 189 |
| 28 | Hà Tĩnh | central | 159 | 18 | 0.8146 | 0 | 151 |
| 29 | Tuyên Quang | north | 92 | 14 | 0.6692 | 0 | 91 |
| 30 | Lạng Sơn | north | 73 | 11 | 0.5595 | 0 | 55 |
| 31 | Điện Biên | north | 56 | 3 | 0.2706 | 0 | 3 |
| 32 | Sơn La | north | 50 | 2 | 0.2336 | 0 | 1 |
| 33 | Lai Châu | north | 48 | 2 | 0.2336 | 0 | 1 |
| 34 | Cao Bằng | north | 33 | 0 | 0.1538 | 1 | 0 |

Cặp tỉnh **khác vùng** nối mạnh nhất (motif `(a)-[e]->(b)`, `a.region ≠ b.region`):

| # | Tỉnh A | Tỉnh B | Công ty chung |
|---|---|---|---|
| 1 | Thành phố Hà Nội (north) | Thành phố Hồ Chí Minh (south) | 3228 |
| 2 | Thành phố Đà Nẵng (central) | Thành phố Hồ Chí Minh (south) | 588 |
| 3 | Thành phố Hà Nội (north) | Thành phố Đà Nẵng (central) | 486 |
| 4 | Thành phố Hải Phòng (north) | Thành phố Hồ Chí Minh (south) | 301 |
| 5 | Phú Thọ (north) | Thành phố Hồ Chí Minh (south) | 273 |
| 6 | Thành phố Hà Nội (north) | Đồng Nai (south) | 244 |
| 7 | Lâm Đồng (central) | Thành phố Hồ Chí Minh (south) | 229 |
| 8 | Khánh Hòa (central) | Thành phố Hồ Chí Minh (south) | 227 |
| 9 | Bắc Ninh (north) | Thành phố Hồ Chí Minh (south) | 218 |
| 10 | Hưng Yên (north) | Thành phố Hồ Chí Minh (south) | 180 |
| 11 | Thành phố Hà Nội (north) | Thành phố Cần Thơ (south) | 171 |
| 12 | Thành phố Hà Nội (north) | Nghệ An (central) | 160 |
| 13 | Gia Lai (central) | Thành phố Hồ Chí Minh (south) | 154 |
| 14 | Đắk Lắk (central) | Thành phố Hồ Chí Minh (south) | 148 |
| 15 | Thành phố Hà Nội (north) | Tây Ninh (south) | 142 |
| 16 | Thành phố Hà Nội (north) | Khánh Hòa (central) | 139 |
| 17 | Nghệ An (central) | Thành phố Hồ Chí Minh (south) | 137 |
| 18 | Ninh Bình (north) | Thành phố Hồ Chí Minh (south) | 124 |
| 19 | Quảng Ninh (north) | Thành phố Hồ Chí Minh (south) | 123 |
| 20 | Thành phố Hà Nội (north) | Thanh Hóa (central) | 122 |

**Nhận xét**
- Thị trường gắn kết toàn quốc qua các công ty tuyển nhiều nơi: ở ngưỡng 20 công ty chung, 33/34 tỉnh nối thành một
  khối, mật độ 0,73; chỉ Cao Bằng (33 công ty) đứng riêng. Vì gần như mọi cặp đều nối, connected components và label
  propagation chỉ ra **1 nhóm** – ngưỡng này quá thấp để thấy cụm thị trường (lần 2 thử ngưỡng cao hơn).
- PageRank xếp TP.HCM và Hà Nội cao nhất (1,50, nối với 32 tỉnh), rồi các tỉnh công nghiệp quanh hai đầu mối (Ninh
  Bình, Đồng Nai, Hải Phòng, Bắc Ninh, Hưng Yên). Các tỉnh miền núi phía Bắc (Lai Châu, Sơn La, Điện Biên) có PageRank
  thấp nhất – ít công ty tuyển ở đó đồng thời tuyển nơi khác.
- Trục Hà Nội – TP.HCM áp đảo (3.228 công ty chung), gấp 5,5 lần cặp thứ hai (Đà Nẵng – TP.HCM, 588). Đà Nẵng là đầu
  mối miền Trung, nối mạnh với cả hai đầu.
- Giới hạn: PageRank của GraphFrames không dùng trọng số cạnh, nên chỉ phản ánh *có nối hay không* ở ngưỡng đã chọn;
  số công ty chung phụ thuộc quy mô tỉnh (tỉnh lớn có nhiều công ty hơn) – chưa chuẩn hóa (ví dụ Jaccard).

## Lần 2 – `--min-shared 100`

`<cần đo>`
