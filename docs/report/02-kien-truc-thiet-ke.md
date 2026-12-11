# 2. Kiến trúc và thiết kế

Bản nháp mục 2 của báo cáo IT4931 (yêu cầu: thiết kế tổng thể Lambda/Kappa, thành phần và vai trò, sơ đồ luồng dữ
liệu và tương tác). Mô tả hệ thống **như đã chạy** ngày 11/12/2026 (`deploy/compat.md`); chi tiết kỹ thuật hơn ở
[`../kien-truc.md`](../kien-truc.md), quyết định và số đo ở các ADR và tài liệu thí nghiệm được dẫn.

## 2.1. Kiểu kiến trúc: Kappa cho đường nạp, batch theo lịch sau bronze

Ba phương án được cân nhắc và đo ([ADR 0001](../adr/0001-lambda-vs-kappa.md),
[`../../benchmarks/batch_vs_streaming.md`](../../benchmarks/batch_vs_streaming.md)):

| | A. Lambda | B. Kappa thuần | **C. Kappa cho nạp + batch theo lịch (chọn)** |
|---|---|---|---|
| Đường nạp | batch + streaming song song, ghép ở tầng phục vụ | chỉ streaming; lịch sử phát lại qua Kafka | streaming là đường chính; batch chỉ nạp lịch sử, ghi **cùng bảng, cùng hàm** |
| Silver/gold | hai bản mã (batch + speed) | streaming liên tục | batch mỗi giờ, `MERGE INTO` idempotent |
| Độ tươi bronze p95 | batch: ≥ chu kỳ lịch | 18,4 s (trigger 10 s) – 61,4 s (trigger 1 phút) | như B |
| Độ phức tạp | cao: hai mã, phải ghép và đối soát | cần MERGE, kiểm tra chất lượng, dbt ở chế độ streaming | thấp–trung bình |

Lý do chọn C:
- **Một mã nạp cho mọi dữ liệu** – tinh thần Kappa. Cả hai đường gọi cùng một hàm `to_bronze`: tin Tinix 2022–2025
  nạp lô (`ingest_tinix.py --sink bronze`, khóa `kafka_topic = 'backfill.tinix'`), tin 2026 đi qua Kafka
  (`jobs.raw.tinix.v1`) rồi job streaming `bronze_jobs`. Sau bronze chỉ có một đường xử lý.
- **Biến đổi cần ngữ nghĩa batch:** silver dùng `MERGE INTO` theo khóa tin, gold cần dbt test, và cổng chất lượng GX
  phải chặn được cả lô trước khi gold được dựng lại – làm đúng ở chế độ batch dễ hơn nhiều.
- **Nghiệp vụ không cần gold dưới một giờ:** báo cáo lương/kỹ năng theo năm chấp nhận độ trễ của lịch chạy. Nhu cầu
  gần thời gian thực (số tin theo tỉnh trong cửa sổ 5 phút) đọc thẳng từ luồng bằng một job streaming riêng
  (`stream_province_windows` → MongoDB), không cần speed layer cho toàn bộ gold.
- Đo được: hai đường cho **cùng tập khóa** (độ đúng 0) trên cùng dữ liệu; số file nhỏ do streaming sinh ra được job bảo
  trì gộp lại trong một chu kỳ.

## 2.2. Luồng dữ liệu tổng thể

```mermaid
flowchart LR
  subgraph SRC["Nguồn"]
    TXH["Tinix parquet trên S3<br/>2022–2025 (lịch sử)"]
    TXL["Tinix 2026<br/>(đóng vai tin mới)"]
    VJ["VietJobs, crawl TopCV/ITviec"]
  end
  subgraph ING["ingest – Kafka (Strimzi, KRaft)"]
    K[("jobs.raw.(nguồn).v1<br/>6 partition, giữ 7 ngày")]
  end
  subgraph LH["lakehouse – S3 (SeaweedFS) + Iceberg (Lakekeeper)"]
    B[("bronze.jobs_raw<br/>bất biến, mỗi message một dòng")]
    S[("silver.job_postings<br/>một dòng mỗi tin, đã chuẩn hóa")]
    SH[("silver.job_postings_history<br/>SCD loại 2")]
    SD[("silver.job_dedup<br/>nhóm tin trùng")]
    SK[("silver.job_skills / job_benefits")]
    G[("gold.* – mart theo năm, tháng, tuần")]
  end
  subgraph SRV["serving"]
    T["Trino"]
    M[("MongoDB")]
  end
  GF["Grafana"]

  TXH -- "Spark lô: ingest_tinix<br/>(MERGE theo id)" --> B
  TXL -- "replay-tinix (200 tin/s)" --> K
  VJ --> K
  K -- "Spark Structured Streaming<br/>bronze_jobs (exactly-once)" --> B
  K -- "stream_province_windows<br/>(cửa sổ 5 phút, watermark)" --> M
  B -- "silver_job_postings<br/>(chuẩn hóa, MERGE)" --> S
  B -- "silver_job_history" --> SH
  S -- "dedup_jobs<br/>(luật WM)" --> SD
  S -- "enrich_jobs<br/>(thư viện WM)" --> SK
  S & SD & SK & SH -- "dbt trên Trino" --> G
  S -- "spark_analytics<br/>(MLlib, window, pivot)" --> M
  G --> T --> GF
  M --> T
```

**Điều phối.** DAG Airflow `joblens_pipeline` chạy mỗi giờ, 8 task **tuần tự**:

```
silver_job_postings → silver_job_history → gx_validate_silver → dedup_jobs → enrich_jobs → dbt_build_gold
  → spark_analytics → iceberg_maintenance
```

GX hỏng thì các task sau không chạy – gold giữ bản cũ đúng thay vì bản mới sai. Mỗi task là một pod
(KubernetesPodOperator); job Spark gửi bằng `spark-submit` lên Kubernetes. Tuần tự là lựa chọn có chủ ý: chạy dbt
(Trino) song song job Spark làm Trino hết bộ nhớ trên máy dev (bài học 6.3). Job streaming `bronze_jobs` chạy ngoài
DAG, liên tục.

## 2.3. Thành phần và vai trò

| Lớp | Thành phần (phiên bản) | Vai trò | Vì sao chọn / phương án khác |
|---|---|---|---|
| Hàng đợi thông điệp | Apache Kafka 4.3 qua Strimzi 1.2 (KRaft, không ZooKeeper) | Bộ đệm có thể phát lại giữa nguồn và xử lý; mỗi nguồn một topic, key = `source_job_id` | Phát lại được là điều kiện của Kappa và của exactly-once; topic khai báo bằng `KafkaTopic` CRD. Đo được: replay chạy khi job đọc chưa bật, dữ liệu nằm chờ trong topic rồi được đọc sau (bài học 3.5) |
| Lưu trữ phân tán | SeaweedFS (S3) | Lưu file: parquet gốc, file dữ liệu và metadata Iceberg, checkpoint, kết quả GX | Tương đương HDFS theo yêu cầu môn; API S3 dùng được cho cả Spark, Trino, pyarrow. Thay MinIO Community (đã vào chế độ bảo trì) |
| Định dạng bảng | Apache Iceberg 1.11 + Lakekeeper (REST catalog) | Bảng giao dịch trên S3: MERGE, snapshot, time travel, phân vùng ẩn, tiến hóa phân vùng | Cho phép ghi một lần theo khóa batch (exactly-once), rollback bằng snapshot (1,9 giây trong demo), đọc từ cả Spark và Trino |
| Xử lý | Apache Spark 4.1 (PySpark) | Nạp lô, streaming, chuẩn hóa, bỏ trùng, làm giàu, phân tích MLlib | Bắt buộc của môn; mapInPandas để chạy thư viện Python của WM phân tán |
| Truy vấn | Trino 483 | SQL trên Iceberg và MongoDB cho dbt, Grafana, kiểm tra | Một engine đọc cả hai kho; dbt-trino |
| Biến đổi SQL | dbt Core 1.x | Dựng gold và chạy test dữ liệu (55 test) | Mỗi bảng gold là một model có test, theo contract ở repo `joblens` |
| Chất lượng | Great Expectations 1.23 | Cổng chất lượng trên silver (15 kỳ vọng) | Chặn pipeline trước gold; kết quả lưu S3 |
| NoSQL | MongoDB 8.0 | Kết quả streaming theo cửa sổ (upsert idempotent theo `_id`), kết quả phân tích Spark | NoSQL theo yêu cầu môn; tài liệu nhỏ, ghi đè/upsert, đọc nhanh cho dashboard |
| Điều phối | Apache Airflow 3.3 | DAG theo giờ, thử lại, phụ thuộc giữa task | Biến/kết nối khai báo qua Helm values |
| Quan sát | Grafana 13.2, Kafka UI, Prometheus 3.17 + kube-state-metrics | Dashboard từ bảng Iceberg; cảnh báo OOMKilled, pod khởi động lại, RAM thấp | Cảnh báo viết từ lỗi đã gặp thật (bài học 2.4, 6.3) |
| Triển khai | Kubernetes (k3d 3 node), Helm | Mọi thành phần là manifest/Helm values trong `deploy/`; 6 namespace theo vai trò | Theo yêu cầu môn (không chỉ Docker); dựng lại từ đầu bằng `scripts/bootstrap-all.sh` |

## 2.4. Các tầng dữ liệu (medallion)

| Tầng | Bảng | Một dòng là | Thiết kế chính |
|---|---|---|---|
| Thô | `s3://joblens/raw/tinix/` | file parquet gốc | Bất biến; không vào git (giấy phép) |
| Bronze | `bronze.jobs_raw` | một message (kể cả bản trùng), payload JSON nguyên trạng | Chỉ ghi thêm; định danh `(kafka_topic, partition, offset)`; phân vùng `days(ingest_ts), source`; message hỏng vào `bronze.ingest_errors` kèm lý do |
| Silver | `silver.job_postings` | một tin, bản mới nhất, đã chuẩn hóa | `MERGE INTO` theo `job_uid`; phân vùng `months(first_seen_ts), bucket(16, job_uid)`; merge-on-read |
| Silver | `silver.job_postings_history` | một phiên bản nội dung của tin (SCD loại 2) | Chỉ ghi dòng thay đổi |
| Silver | `silver.job_dedup` | nhóm trùng của một tin | Luật `tinix/clean.py` của WM chạy trên Spark (mục 2.5) |
| Silver | `silver.job_skills`, `silver.job_benefits` | một kỹ năng / nhóm đãi ngộ trong một câu | Thư viện WM ghim commit, chạy phân tán; tăng dần theo `updated_ts` |
| Staging | `staging.int_*` | bảng đếm trung gian | Tính phần nặng một lần cho các mart (Trino không lưu tạm CTE) |
| Gold | `gold.mart_skill_demand_yearly`, `gold.mart_benefit_share_yearly`, `gold.mart_salary_role_region`, … | một ô phân tích | dbt + test; theo năm chỉ đếm tin Tinix đại diện, có khoảng tin cậy Wilson |
| NoSQL | MongoDB `province_windows`, `analytics_*` | cửa sổ 5 phút × tỉnh; kết quả Spark | upsert theo `_id` / ghi đè mỗi lần chạy |

Hợp đồng dữ liệu (schema message `job_posting.v1`, cột và bên ghi từng bảng) nằm ở repo dùng chung `joblens`; đổi
hợp đồng sửa ở đó trước rồi mới sửa code (ví dụ: đổi bên ghi `silver.job_dedup` sang repo này, PR #8).

## 2.5. Các quyết định thiết kế chính

**Exactly-once cho đường luồng.** `foreachBatch` + `append` chỉ là *at-least-once*: driver chết giữa lúc ghi Iceberg
và lúc ghi checkpoint thì batch bị ghi hai lần. Mỗi lần ghi gắn khóa `<query id>:<batch id>` vào summary của snapshot
Iceberg; trước khi ghi, job tìm khóa đó trong bảng metadata `snapshots` – chi phí theo số snapshot, không theo số dòng.
Thử bằng cách làm sập thật: giết driver giữa lúc phát lại 3.000 tin, và tự sập đúng sau commit Iceberg trước
checkpoint – cả hai lần bronze đủ 3.000 dòng, 0 trùng, lần sau có 1 batch được nhận ra là đã ghi
([`../thi-nghiem-tinix.md`](../thi-nghiem-tinix.md) G8).

**Hai đường nạp, một bảng, một hàm.** Đường lô ghi bằng `MERGE` theo `(kafka_topic, kafka_offset = id)` nên chạy lại
không sinh trùng; đọc parquet theo từng row group trong `mapInPandas` (image không có Hadoop S3A), mỗi task Spark một
row group.

**Bỏ trùng: luật của WM, chạy theo cách của BD.** Báo cáo WM đếm Tinix sau bỏ trùng; nếu BD không bỏ trùng thì hai
báo cáo lệch số. Ranh giới giữa hai repo (ADR 0001 D5 ở `joblens`): BD không tự đặt luật. `dedup_jobs` gọi đúng hàm
chuẩn hóa của WM trong `mapInPandas`, chỉ đưa khóa băm SHA-1 qua shuffle (thay vì cả mô tả), nhóm bằng Window, ghi
`MERGE` chỉ những dòng đổi nhóm, và bỏ qua cả job khi silver không đổi. Kết quả: 452.001 tin đại diện so với 452.033
của WM (lệch 0,007 %; khác biệt nhỏ ghi trong docstring job).

**Tăng dần thay vì tính lại.** `enrich_jobs` chỉ xử lý tin có `updated_ts` sau lần chạy thành công trước: lần tính lại
toàn bộ ~18 phút, lần chạy thường 1 phút 33 giây. `silver_job_history` chỉ ghi dòng thay đổi; mart tuần chỉ tính lại
tuần có thay đổi.

**Bố cục bảng và bảo trì.** Phân vùng ẩn của Iceberg (`days`, `months`, `bucket`) để lọc theo thời gian và nối theo
`job_uid` không quét toàn bảng; merge-on-read cho bảng được MERGE thường xuyên, kèm `iceberg_maintenance` mỗi lần DAG
chạy (gộp file nhỏ, áp dòng xóa, xóa snapshot cũ). Bài học: một UPDATE toàn bảng trên merge-on-read sinh một dòng xóa
cho mỗi tin và làm Trino hết bộ nhớ khi đọc (bài học 4.3) – đã sửa để tính `is_active` ngay lúc MERGE.

**Cấu hình bộ nhớ theo loại việc.** Lỗi lặp lại nhiều nhất khi lên ~600 nghìn tin là container bị `OOMKilled` vì bộ
nhớ **ngoài heap** (worker Python của UDF/mapInPandas, bộ đệm giải nén Parquet, bộ nhớ native của Trino) chứ không phải
heap Java. Job JVM/UDF dùng heap 1,5 GB + overhead 1,5 GB, job gần như toàn Python dùng 1 GB + 2 GB, Trino nâng limit
container lên 3 GiB giữ nguyên heap (bài học 2.4, 6.3). Bảng trung gian `staging.int_*` và bỏ `count(distinct)` trong
mart lương để truy vấn gold nằm trong trần 600 MB/node.

**Chất lượng là cổng, không phải báo cáo.** GX chạy giữa silver và gold; lần đầu với Tinix nó chặn pipeline vì 15,43 %
tin không có tỉnh – điều tra ra lỗi đọc địa chỉ trong code (bài học 1.5), sửa code chứ không hạ ngưỡng.

## 2.6. Triển khai

```mermaid
flowchart TB
  subgraph k3d["Cụm k3d 'joblens' – 1 server + 2 agent, WSL 11 GiB"]
    direction LR
    I["ingest<br/>Strimzi operator, Kafka"]
    L["lakehouse<br/>SeaweedFS, Lakekeeper + Postgres"]
    C["compute<br/>Spark driver/executor, pod task Airflow"]
    O["orchestration<br/>Airflow"]
    S["serving<br/>Trino, MongoDB, mining-service"]
    MON["monitoring<br/>Grafana, Kafka UI, Prometheus"]
  end
```

- Mọi thứ khai báo trong `deploy/` (Helm values có ghim phiên bản, manifest, `KafkaTopic` CRD); không sửa tay trên cụm.
- Bí mật tạo thành Secret khi cài, không nằm trong git. Image tag theo commit (`0.1.0-<sha>`), không dùng `latest`.
- Hai profile: `full` (máy 16 GB) và `lite` (8 GB: một node, Spark local mode, bỏ Prometheus).
- Mỗi lần chạy chốt số ghi một dòng `deploy/compat.md` để dựng lại đúng phiên bản.

## 2.7. Tương tác với các repo khác của đồ án

| Repo | Repo này nhận | Repo này cung cấp |
|---|---|---|
| `joblens` (dùng chung) | schema message, contract bảng, phiên bản | – (đổi contract qua PR ở đó) |
| `Web-mining-joblens` | thư viện từ điển kỹ năng, luật đãi ngộ, luật bỏ trùng ở commit ghim (`WM_LIB_REF`); image `mining-service` | bảng silver/gold để WM đọc; chạy luật của WM ở quy mô cả kho |
| `PTTKHT-joblens` | – | bảng gold và MongoDB cho API/giao diện |
