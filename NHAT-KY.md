# Nhật ký thay đổi – Big-Data-Storage-and-Processing-joblens

Chỉ ghi sự kiện đáng nhớ: đổi hợp đồng hoặc file cấu hình chung, ghép hệ thống, chốt số liệu, quyết định quan trọng. Việc thường ngày đã có lịch sử git. Mục mới đặt trên cùng, vài dòng là đủ – xem [repo-routing](https://github.com/BD-WM-SA-D/joblens/blob/main/docs/repo-routing.md), mục Nhật ký.

## 2026-12-11 · LTD6205 · không qua PR

- **Thêm:** `spark-jobs/dedup_jobs.py` – áp luật bỏ trùng của WM (`tinix/clean.py` bước 2–3, hàm `nfc`/`low` của WM ghim commit) trên cả kho tin, ghi `silver.job_dedup` (MERGE chỉ dòng đổi nhóm; bỏ qua khi silver không đổi); task `dedup_jobs` trong DAG; dbt `staging.int_unique_jobs`, `staging.int_job_totals`; test so kết quả với bản sao nguyên văn luật WM.
- **Sửa:** `gold.mart_skill_demand_yearly`, `gold.mart_benefit_share_yearly` chỉ đếm tin đại diện (khớp báo cáo WM: 606.878 → ~452 nghìn tin); bảo trì Iceberg thêm `silver.job_dedup`; ADR 0002, `kien-truc.md`.
- **Lý do:** báo cáo WM 11/12 đếm Tinix sau bỏ trùng; gold của BD đếm cả tin trùng nên hai báo cáo lệch số.
- **Ảnh hưởng repo khác:** `joblens` – PR `feat/bd-ghi-job-dedup` (`silver.job_dedup` 0.2.0 đổi bên ghi sang BD, gold theo năm 0.2.0) phải merge trước, rồi `uv lock --upgrade-package joblens-contracts`; WM – đổi luật bỏ trùng thì báo BD đổi `WM_LIB_REF`. Đã nhắn nhóm: <chưa>.
- **AI:** Claude Code – dedup_jobs, dbt, DAG, test, docs; <người kiểm tra> đã kiểm tra

## 2026-12-07 · LTD6205 · không qua PR

- **Thêm:** `spark-jobs/ingest_tinix.py` (Tinix → bronze bằng Spark, → Kafka `jobs.raw.tinix.v1`), `spark-jobs/enrich_jobs.py` (thư viện WM ghim commit → `silver.job_skills`, `silver.job_benefits`), `deploy/data/upload-tinix.sh`, `replay-tinix.sh`, topic `jobs.raw.tinix.v1`, dbt `mart_skill_demand_yearly` (khoảng tin cậy Wilson/Newcombe), `mart_benefit_share_yearly`, ADR 0002, `docs/thi-nghiem-tinix.md`, test.
- **Sửa:** DAG bỏ `bronze_reviews` và các task `mining_*` (WM gỡ image batch), thêm `enrich_jobs`; `deploy/mining/install.sh` chỉ còn mining-service; image Spark chép thư viện WM (`deploy/lib.sh vendor_wm_lib`); GX nhận nguồn `tinix`; mart theo tháng bỏ `tinix`.
- **Lý do:** WM lấy Tinix làm dữ liệu chính, gỡ crawler và image batch (WM PR #9, 06/12/2026).
- **Ảnh hưởng repo khác:** `joblens` – PR `feat/nguon-tinix` (nguồn `tinix`, đổi bên ghi 2 bảng silver, 2 bảng gold mới) phải merge trước; WM – sửa `tests/test_env.py` (bên ghi `silver.job_skills`); PTTKHT – thêm 2 bảng gold theo năm. Đã nhắn nhóm: <chưa>.
- **AI:** Claude Code – code nạp Tinix, enrich_jobs, DAG, dbt, test, docs; <người kiểm tra> đã kiểm tra

## 2026-11-29 (tối) · LTD6205 · không qua PR

- **Sửa:** DAG thêm `mining_benefits` (`benefit-extractor` → `silver.job_benefits`); `mining_tables.py` tạo `silver.job_benefits`; `images.env` + `install.sh`: `absa-scorer` 0.1.2-3d0326c, `benefit-extractor` 0.1.0-3e95109, `mining-service` 0.2.0-3e95109; `deploy/mining/mining-service.yaml` (Deployment + Service, namespace `serving`); `report-real-ingest.sh` mục 6 thêm đãi ngộ và số dòng trùng của review_aspects.
- **Lý do:** WM gửi image mới 29/11 (PR #6, #7): sửa dòng trùng của absa, bài đãi ngộ, dịch vụ gợi ý trực tuyến (ADR 0002).
- **Ảnh hưởng repo khác:** cần merge joblens PR #2 (contract `silver.job_benefits`); PTTKHT đặt `JOBLENS_MINING_URL=http://mining-service.serving.svc.cluster.local:8091`. Đã nhắn nhóm: <chưa>.
- **AI:** Claude Code – sửa DAG, script cài image, manifest, test, docs; <người kiểm tra> đã kiểm tra

## 2026-11-29 · LTD6205 · không qua PR

- **Sửa:** `airflow/dags/joblens_pipeline.py` (bỏ `mining_dedup`, `mining_skills` giới hạn 2 CPU), `deploy/mining/images.env` + `install.sh` (commit riêng từng image: skill-extractor `0a4b9c1`, absa-scorer `17b4730`; `STUB_MISSING=1`), `deploy/airflow/install.sh`, dbt gold `mart_skill_demand_monthly`, `dim_company` (đếm theo `job_uid`), `sources.yml`, `scripts/report-real-ingest.sh` (mục 6 theo nguồn, 6b), test, docs.
- **Lý do:** WM bỏ dedup và giao skill-extractor tối ưu CPU (issue #5, đề xuất ghép của WM 28/11).
- **Ảnh hưởng repo khác:** `joblens` – PR sửa mô tả `job_count` của 3 contract gold (cần merge trước); PTTKHT – số tin gold có thể đếm một việc hai lần. Đã nhắn nhóm: <chưa>.
- **AI:** Claude Code – sửa DAG, script, dbt, test, docs; <người kiểm tra> đã kiểm tra

## 2026-10-17 · LTD6205 · không qua PR

- **Tạo:** `deploy/kafka/`, `deploy/storage/`, `deploy/trino/`, `deploy/spark/`, `deploy/lib.sh`, `deploy/smoke-e2e.sh`, `deploy/README.md`, `spark-jobs/bronze_jobs.py`, `spark-jobs/Dockerfile`, `tests/test_bronze_jobs.py`, `pyproject.toml`, `uv.lock`
- **Sửa:** `deploy/compat.md` (dòng chạy đầu tiên)
- **Xóa:** –
- **Lý do:** ghép hệ thống lần đầu (walking skeleton P1): fixtures → Kafka → Spark streaming → Iceberg bronze.jobs_raw → Trino
- **Ảnh hưởng repo khác:** smoke test ghi fixtures vào `jobs.raw.topcv.v1` (topic của Web-mining); cần chốt phiên bản SeaweedFS, Postgres trong `joblens/versions.md`
- **AI:** Claude – soạn manifest, Helm values, script cài đặt, job Spark bronze và test; <người kiểm tra> đã kiểm tra

## 2026-10-02 · Hoang Le · chưa có PR

- **Tạo:** –
- **Sửa:** `.env.example` (C – thêm biến đăng nhập S3/Trino, `JOBLENS_SEARCH_URL`, ADR 0001 D7); `AGENTS.md` (C – phạm vi repo theo ADR 0001); `.gitignore`, `.pre-commit-config.yaml` (C – chỉ đổi dòng chú thích đầu file)
- **Xóa:** –
- **Lý do:** đồng bộ file cấu hình chung sau khi repo `joblens` thêm hợp đồng dữ liệu và ADR 0001
- **Ảnh hưởng repo khác:** đồng bộ cùng lúc ở cả 4 repo – xem `joblens/NHAT-KY.md`
- **AI:** Claude Code (Claude Opus 5.5) – soạn schema, contract, script, sửa docs theo phương án đề xuất của ADR 0001; <người kiểm tra> đã kiểm tra

## 2026-10-02 · Hoang Le · chưa có PR

- **Tạo:** `AGENTS.md`, `CLAUDE.md`, `.cursor/rules/joblens.mdc` (C – đồng bộ từ joblens, có dòng `ĐỒNG BỘ TỪ`)
- **Sửa:** –
- **Xóa:** –
- **Lý do:** quy tắc làm việc cho AI agent (Codex, Claude Code, Cursor): tra repo-routing trước khi tạo file, ghi nhật ký, những việc không được làm, phạm vi riêng của repo này
- **Ảnh hưởng repo khác:** đồng bộ cùng lúc ở cả 4 repo – xem `joblens/NHAT-KY.md`
- **AI:** Claude Code (Claude Opus 5.5) – soạn quy tắc và script đồng bộ; <người kiểm tra> đã kiểm tra

## 2026-10-02 · Hoang Le · không qua PR (giai đoạn khởi tạo)

- **Tạo:** `NHAT-KY.md` (D)
- **Sửa:** `.gitignore`, `.pre-commit-config.yaml`, `.env.example`, `.gitattributes`, `CONTRIBUTING.md` (C – đồng bộ từ joblens, thêm dòng `ĐỒNG BỘ TỪ`; CONTRIBUTING thêm bước tra repo-routing và ghi nhật ký)
- **Xóa:** –
- **Lý do:** áp dụng quy ước file nào lên repo nào và nhật ký thay đổi
- **Ảnh hưởng repo khác:** đồng bộ cùng lúc ở cả 4 repo – xem `joblens/NHAT-KY.md`
- **AI:** Claude Code – dựng khung, soạn nội dung; <người kiểm tra> đã kiểm tra

## 2026-10-02 · Hoang Le · không qua PR (giai đoạn khởi tạo)

- **Tạo:** khung thư mục `deploy/`, `spark-jobs/`, `dbt/`, `gx/`, `airflow/dags/`, `event-generator/`, `benchmarks/`, `docs/adr/` (B); `deploy/compat.md` (B); `README.md` (D, ghi tên repo mới `Big-Data-Storage-and-Processing-joblens`); file cấu hình chung (C)
- **Sửa:** –
- **Xóa:** –
- **Lý do:** khởi tạo repo theo docs/project-plan/08; gộp commit "Initial commit" do GitHub tự sinh, giữ README của repo
- **Ảnh hưởng repo khác:** không
- **AI:** Claude Code – dựng khung, soạn nội dung; <người kiểm tra> đã kiểm tra
