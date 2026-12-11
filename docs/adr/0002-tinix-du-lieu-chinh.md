<!-- LIÊN QUAN: Web-mining-joblens/README.md, Web-mining-joblens/tinix/clean.py – WM đổi dữ liệu hay bộ trích thì xem lại -->
# ADR 0002 – Tinix làm dữ liệu chính; nền tảng tự chạy bộ trích của Web Mining

- **Trạng thái:** Đề xuất – chờ nhóm duyệt (`<người kiểm tra>`); phần hợp đồng ở PR `joblens` `feat/nguon-tinix`
- **Ngày:** 2026-12-07
- **Người viết:** `<tên>` · **Người kiểm tra:** `<người kiểm tra>`
- **Liên quan:** ADR 0001 (Lambda hay Kappa), Web Mining PR #9 (06/12/2026, merge `667fc98`)

## Bối cảnh

Ngày 06/12/2026 nhóm Web Mining (WM) đổi hướng (PR #9):

- Dữ liệu chính là bộ **Tinix Vietnamese Job Descriptions** (Hugging Face `tinixai/vietnamese-job-descriptions`;
  Le et al., CareerPathKG, EACL 2026 Industry Track; giấy phép CC BY-NC 4.0): 606.878 tin gốc, còn 451.940 tin sau
  làm sạch của WM, mọi ngành, năm 2022 → đầu 2026. Chỉ có **năm** đăng, không có ngày hay URL.
- Gỡ crawler, producer Kafka và các **image batch** (skill-extractor, benefit-extractor, absa-scorer) – bản cũ ở tag
  `archive/truoc-tinix`. WM chạy mọi bài trên file parquet cục bộ, không còn ghi bảng nào của nền tảng.
- Giữ `mining-service` (API trực tuyến cho app, ADR 0002 của `joblens`), chỉ mục dựng từ tin Tinix 2026.

Hệ quả cho nền tảng: (1) không còn nguồn sự kiện thật vào Kafka; (2) không còn ai ghi `silver.job_skills`,
`silver.job_benefits` – các task `mining_*` của DAG chạy image đã bị xóa; (3) dữ liệu lớn hơn ~500 lần so với đợt crawl
888 tin, đúng tầm "dữ liệu lớn" của môn.

## Quyết định

**D1. Tinix vào nền tảng theo hai đường nạp, một đường xử lý (giữ ADR 0001).**

| Đường | Dữ liệu | Cách nạp | Vai trò |
|---|---|---|---|
| Lô | tin 2022–2025 (~410 nghìn sau làm sạch của WM) | `spark-jobs/ingest_tinix.py --sink bronze`: Spark đọc parquet trên S3, `mapInPandas` đổi sang `job_posting.v1`, `MERGE` vào `bronze.jobs_raw` theo `(backfill.tinix, id)` | lịch sử: xu hướng theo năm, nền cho gold |
| Luồng | tin 2026 (~42 nghìn) | `deploy/data/replay-tinix.sh` → topic `jobs.raw.tinix.v1` (6 partition) → `bronze_jobs` (Structured Streaming, exactly-once qua checkpoint + Iceberg) | "tin mới đăng": độ trễ, watermark, cảnh báo việc làm, `is_active` |

Sau bronze chỉ có một mã: `silver_job_postings` → `silver_job_history` → GX → `enrich_jobs` → dbt gold. Đây vẫn là
lựa chọn của ADR 0001 (nạp kiểu Kappa + tính lại theo lịch); Tinix chỉ thay nguồn. Chia theo năm vì năm 2026 chưa trọn
nên đóng vai dữ liệu đang đến, và `is_active` (tin thấy trong 7 ngày) đúng nghĩa: tin lịch sử hết hạn, tin vừa replay
còn mở – app (PTTKHT) chỉ hiện tin còn mở.

**D2. Thời gian:** tin đường lô có `crawl_ts` = 01/01 của năm đăng; tin đường luồng có `crawl_ts` = lúc gửi.
`date_posted` để null – không bịa ngày. Gold theo năm: `gold.mart_skill_demand_yearly`,
`gold.mart_benefit_share_yearly` (contract mới ở `joblens`); các mart theo tháng/tuần bỏ `tinix`.

**D3. Nền tảng tự chạy bộ trích của WM.** Spark job `enrich_jobs` gọi **nguyên trạng** từ điển kỹ năng
(`service.skills.SkillCatalog`) và luật đãi ngộ (`ie.dai_ngo_rules`, tách câu như WM) ở commit ghim
`WM_LIB_REF` (`deploy/mining/images.env`); `deploy/lib.sh` chép thư viện vào image Spark (`/opt/wm`). Contract
`silver.job_skills`, `silver.job_benefits` 0.2.0 đổi bên ghi sang BD; cột không đổi. BD không sửa luật hay từ điển –
đổi bộ trích là việc của WM, BD chỉ đổi commit ghim. PhoBERT (trích kỹ năng có học) không chạy trong nền tảng: cần
GPU/torch, WM chỉ chạy trên mẫu 48 nghìn tin; từ điển là bản WM dùng cho toàn bộ Tinix.

**D4. Dữ liệu cá nhân:** email/số điện thoại được che ở bước nạp (`ingest_tinix.mask_pii`, nhãn `<EMAIL>`,
`<PHONE>` như WM) – trước khi vào Kafka hay bronze.

## Vì sao không chọn cách khác

- **Nhận file kết quả của WM (parquet kỹ năng/đãi ngộ theo `id`) rồi nạp vào silver:** nhanh nhất nhưng nền tảng
  thành nơi chép file; tin mới qua luồng không bao giờ có kỹ năng. Chạy bộ trích trong Spark làm được cả hai đường và
  là phần xử lý phân tán thật (UDF Python trên Arrow, chia việc theo băm `job_uid`).
- **Đưa cả 600 nghìn tin qua Kafka:** được (Kappa thuần), nhưng tốn giờ ở tốc độ replay của máy dev và không thêm điều
  gì cho câu hỏi của môn – đã đo batch vs streaming ở thí nghiệm A/B (ADR 0001). Giữ Kafka cho phần có ý nghĩa thời
  gian thực (năm 2026).
- **Giữ crawler ở BD:** trái ADR 0001 D1 (crawler thuộc WM) và WM đã gỡ vì điều khoản trang nguồn.

## Đối chiếu yêu cầu bài tập lớn (trang môn IT4043E/IT4931)

| Yêu cầu | Sau quyết định này |
|---|---|
| Hệ thống đầu-cuối: thu thập → xử lý → lưu trữ → trực quan | parquet Tinix (S3) + replay Kafka → Spark (batch + Structured Streaming) → Iceberg/MongoDB → Trino/Grafana, `mining-service` |
| Lambda **hoặc** Kappa | Kappa cho đường nạp + tính lại theo lịch (ADR 0001), nay hai đường nạp cho Tinix (D1) |
| Spark | thêm `ingest_tinix` (đọc parquet phân tán, `mapInPandas`), `enrich_jobs` (UDF Python trên Arrow, repartition theo băm, cache, ghi Iceberg overwrite/DELETE+append) |
| Lưu trữ phân tán | SeaweedFS (S3) + Iceberg: bronze ~600 nghìn tin, phân vùng `days(ingest_ts), source`; silver/kết quả trích chia `bucket(16, job_uid)` |
| Hàng đợi | Kafka `jobs.raw.tinix.v1` (KafkaTopic CRD) |
| NoSQL | MongoDB (`province_windows`, `analytics_*`) – không đổi |
| Kubernetes | không đổi (k3d) |
| Kỹ năng Spark: tổng hợp phức tạp, UDF, join, tối ưu, streaming, phân tích | thêm khoảng tin cậy Wilson/Newcombe trong gold theo năm (thống kê); UDF `mapInPandas` một-vào-nhiều-ra; đo ở [`../thi-nghiem-tinix.md`](../thi-nghiem-tinix.md) |

## Hệ quả và rủi ro

- **Hợp đồng:** PR `joblens` (nguồn `tinix`, đổi bên ghi, 2 bảng gold) phải được nhóm đồng ý trước khi push repo này.
  Test `tests/test_env.py` của WM kiểm `writer_repo` của `silver.job_skills` là WM – WM cần sửa khi cập nhật contract.
- **Giấy phép CC BY-NC 4.0:** chỉ học tập/nghiên cứu, trích dẫn Tinix trong báo cáo và demo; không đăng lại dữ liệu.
- **Review công ty (ABSA):** không còn nguồn mới (Tinix không có review, crawler đã gỡ). `silver.review_aspects` và
  `gold.mart_company_aspect_sentiment` giữ dữ liệu 144 review cũ; task `bronze_reviews` rời khỏi DAG (chạy tay được).
- **mining-service:** đang chạy bản `0.2.0-3e95109` (chỉ mục 888 tin crawl); bản chỉ mục Tinix 2026 chờ WM gửi image.
- **Ngành:** `category_source` là ngành công ty của Tinix, không phải ngành theo chức năng công việc của bộ phân loại
  WM (cần file mô hình, chưa giao). Ghi rõ trong báo cáo khi so số theo ngành với WM.
- **Trùng lặp (cập nhật 11/12/2026):** bronze và silver vẫn giữ mọi `id` Tinix (~606 nghìn tin – lịch sử đầy đủ).
  Spark job `dedup_jobs` áp đúng luật bỏ trùng của WM (`tinix/clean.py` bước 2–3, hàm chuẩn hóa của WM ở commit
  ghim) và ghi `silver.job_dedup` (contract 0.2.0 đổi bên ghi sang BD, joblens PR `feat/bd-ghi-job-dedup`); gold theo
  năm chỉ đếm tin đại diện nên số khớp báo cáo WM (~452 nghìn tin). Khác WM ở hai điểm nhỏ, ghi trong docstring job:
  trùng y hệt giữ tin `id` nhỏ nhất (WM giữ tin đứng trước trong file), và so trên văn bản đã che SĐT/email. Bước 4
  của WM (93 tin quá ngắn) là lọc chất lượng, không áp.
- **Bộ trích bằng từ điển** có precision cao (WM: 0,913 strict trên phiếu kiểm Tinix) nhưng recall thấp ngoài IT;
  số kỹ năng theo ngành không phải IT thấp hơn thực tế – nêu trong giới hạn.
