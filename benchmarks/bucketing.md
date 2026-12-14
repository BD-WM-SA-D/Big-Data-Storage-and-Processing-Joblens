# Bucketing: join theo khóa bucket không cần shuffle (storage-partitioned join) – kết quả

Số liệu do `spark-jobs/bench_bucketing.py` in ra log và ghi `s3://joblens/reports/bucket-bench/<thời điểm>.json`
(cách làm: [`../docs/thi-nghiem-tinix.md`](../docs/thi-nghiem-tinix.md) G10). Chép nguyên văn; chưa chạy thì để
`<cần đo>`.

## Lần 1 – 2026-12-14 18:18 (giờ VN)

- Mã: sau commit `fix(bench): bench_bucketing lưu kết quả trước khi dọn bảng…`; Spark local mode `local[2]`
  (`EXECUTORS=0`, driver 2 GB), `spark.sql.shuffle.partitions=4`, `--repeat 3` (1 lần làm nóng + 3 lần đo). Hai cấu
  hình cùng tắt AQE và broadcast. Kết quả JSON: `s3://joblens/reports/bucket-bench/20261214T111818Z.json`.
- Bảng: `lab.spj_jobs_*` ← `silver.job_postings` (657.843 dòng), `lab.spj_snapshot_*` ← `silver.job_postings_snapshot`
  (2.610.550 dòng), cùng `PARTITIONED BY (bucket(16, job_uid))`; chép bảng mất ~3 phút, đo hai cấu hình ~1,5 phút.
- Truy vấn: số ngày xuất hiện trung bình theo cấp bậc = jobs ⋈ (snapshot gộp theo `job_uid`) → gộp theo `level_code`.

| Cấu hình | Trung vị (s) | Min (s) | Max (s) | Exchange theo `job_uid` | Sort-merge join | Shuffle ghi (MB) | Dòng kết quả |
|---|---|---|---|---|---|---|---|
| `shuffle` (SPJ tắt) | 5.97 | 5.66 | 8.61 | 2 | True | 53.63 | 8 |
| `spj` (SPJ bật) | 5.71 | 5.1 | 6.79 | 0 | True | 0.01 | 8 |

Hai cấu hình cho cùng kết quả: True.

Kế hoạch `spj` (rút gọn): cả hai `BatchScan` có `groupedBy=job_uid_bucket`; phép gộp theo `job_uid` phía snapshot và
`SortMergeJoin [job_uid]` chạy ngay trên dữ liệu đã nhóm theo bucket – Exchange duy nhất còn lại là
`hashpartitioning(level_code)` cho phép gộp cuối (8 nhóm).

**Nhận xét**
- Bucketing **có tác dụng thật**: Spark dùng phân vùng `bucket(16, job_uid)` của Iceberg để bỏ cả hai lần shuffle theo
  khóa join – dữ liệu shuffle ghi giảm từ 53,63 MB còn 0,01 MB (phần còn lại là phép gộp 8 cấp bậc).
- Thời gian chỉ giảm ~4 % (5,97 → 5,71 s), nằm trong dao động giữa các lần đo: ở chế độ local mọi shuffle là ghi đĩa
  cục bộ, không qua mạng, nên bỏ shuffle tiết kiệm ít. Trên cụm nhiều executor, shuffle 53 MB qua mạng mới là chi phí
  đáng kể – chưa đo.
- Điều kiện: hai bảng phải **cùng** `bucket(N, khóa)` và không có trường phân vùng khác. Silver thật còn
  `months(first_seen_ts)` nên job phải chép sang bảng lab; muốn dùng trên bảng thật phải đổi phân vùng ở contract
  (repo `joblens`).
- Lượt chạy 1 và 2 (cùng ngày) lỗi: sắp xếp `level_code` NULL; `DROP TABLE … PURGE` lỗi NoSuchKey 404 sau khi đã đo
  làm mất kết quả – đã sửa cho in/lưu kết quả trước khi dọn bảng.
