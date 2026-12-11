"""
### joblens_pipeline – điều phối tầng batch của nền tảng JobLens (IT4931)

```
silver_job_postings → silver_job_history → gx_validate_silver → dedup_jobs → enrich_jobs → dbt_build_gold → spark_analytics
  → iceberg_maintenance
```

Dữ liệu chính là Tinix (docs/adr/0002-tinix-du-lieu-chinh.md), hai đường nạp vào cùng bronze: tin lịch sử 2022–2025
nạp lô bằng `spark-jobs/ingest_tinix.py --sink bronze`; tin 2026 replay qua Kafka `jobs.raw.tinix.v1` → job streaming
`bronze_jobs` (chạy liên tục ngoài DAG). DAG này xử lý phần sau bronze – một mã cho cả hai đường (ADR 0001).

- **silver_job_postings** – Spark đọc phần bronze mới (mốc `joblens.bronze_watermark`), chuẩn hóa, `MERGE INTO`
  `silver.job_postings` và ghi ảnh chụp ngày vào `silver.job_postings_snapshot`.
- **silver_job_history** – Spark tính lại lịch sử phiên bản (SCD loại 2) của các tin có bản crawl mới, từ mọi lần
  crawl trong bronze, rồi một lệnh `MERGE INTO` vào `silver.job_postings_history` (chỉ ghi dòng thay đổi).
- **enrich_jobs** – Spark chạy bộ trích kỹ năng (từ điển) và luật đãi ngộ của Web Mining (thư viện ghim commit,
  `deploy/mining/images.env`) trên các tin đổi từ lần chạy thành công trước → `silver.job_skills`,
  `silver.job_benefits` (contract 0.2.0: BD ghi). Từ 06/12/2026 WM gỡ image batch nên không còn task `mining_*`.
- **gx_validate_silver** – Great Expectations kiểm tra silver (khóa, danh mục, khoảng lương, mã tỉnh, độ phủ);
  có kỳ vọng hỏng thì task đỏ và hai task sau không chạy – gold giữ bản cũ, không bị ghi đè bằng dữ liệu sai.
- **dbt_build_gold** – `dbt build` trên Trino: `gold.dim_location`, `gold.mart_salary_role_region`, hai mart tăng dần
  `gold.mart_hiring_weekly`, `gold.mart_job_changes_weekly` (chỉ tính lại tuần có thay đổi), các bảng từ kỹ năng/
  đãi ngộ (`dim_skill`, `mart_skill_demand_monthly`, `mart_skill_demand_yearly`, `mart_benefit_share_yearly`) và
  review cũ (`dim_company`, `mart_company_aspect_sentiment`), cùng test dữ liệu;
  test lỗi thì task đỏ, dữ liệu gold sai không được coi là xong.
- **spark_analytics** – phân tích bằng Spark (pivot, hàm tổng hợp tùy biến, broadcast/sort-merge join, window,
  thống kê, MLlib) → MongoDB `analytics_*`; kế hoạch thực thi lưu ở `s3://joblens/reports/spark-plans/`.
- **iceberg_maintenance** – gộp file nhỏ do streaming sinh ra, gộp manifest, xóa snapshot cũ (giữ 10 bản gần nhất).

Mỗi task là một pod trong namespace `compute`. Image lấy từ Airflow Variable `joblens_spark_image`,
`joblens_dbt_image` – khai báo qua Helm values (`deploy/airflow/install.sh`), không nhập tay trên giao diện.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone

from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
from airflow.sdk import DAG
from kubernetes.client import models as k8s

import joblens_spark as js

SPARK_IMAGE = "{{ var.value.joblens_spark_image }}"
DBT_IMAGE = "{{ var.value.joblens_dbt_image }}"
# 0 = Spark local mode trong pod task (máy 8 GB, JOBLENS_PROFILE=lite); mặc định 1 executor
SPARK_EXECUTORS = "{{ var.value.get('joblens_spark_executors', '1') }}"
# Chạy tăng dần: chỉ tin có updated_ts (do silver_job_postings đặt lúc MERGE) từ lần chạy thành công trước. Gối lên
# phần của lần trước một chút là chủ ý – enrich_jobs ghi bằng "xóa theo job_uid rồi ghi" nên xử lý lại không sinh trùng.
# Lần chạy đầu (chưa có lần thành công) truyền chuỗi rỗng → xử lý toàn bộ và thay cả bảng. Trigger với
# {"mining_full_refresh": true} (Airflow → Trigger → Run config) cũng vậy: dùng khi đổi WM_LIB_REF (bản từ điển/luật
# mới) cần chạy lại trên mọi tin.
CHANGED_SINCE = js.CHANGED_SINCE


def _field_env(name: str, path: str) -> k8s.V1EnvVar:
    return k8s.V1EnvVar(
        name=name,
        value_from=k8s.V1EnvVarSource(
            field_ref=k8s.V1ObjectFieldSelector(field_path=path)
        ),
    )


def spark_task(
    task_id: str, job: str, args: list[str] | None = None, **kw
) -> KubernetesPodOperator:
    """Task chạy một Spark job (pod này là driver, client mode)."""
    return KubernetesPodOperator(
        task_id=task_id,
        name=f"joblens-{task_id.replace('_', '-')}",
        namespace=js.NAMESPACE,
        service_account_name=js.SERVICE_ACCOUNT,
        image=SPARK_IMAGE,
        image_pull_policy="IfNotPresent",
        cmds=["bash", "-c"],
        arguments=[js.spark_submit_script(job, args or [], **kw)],
        env_vars=[
            _field_env("POD_IP", "status.podIP"),
            _field_env("POD_NAME", "metadata.name"),
            k8s.V1EnvVar(name="JOBLENS_SPARK_IMAGE", value=SPARK_IMAGE),
            k8s.V1EnvVar(name="JOBLENS_SPARK_EXECUTORS", value=SPARK_EXECUTORS),
            *(k8s.V1EnvVar(name=k, value=v) for k, v in js.CLUSTER_ENV.items()),
        ],
        env_from=[
            k8s.V1EnvFromSource(secret_ref=k8s.V1SecretEnvSource(name=js.S3_SECRET)),
            # MongoDB (deploy/mongodb); optional → task không cần MongoDB vẫn chạy khi chưa cài
            k8s.V1EnvFromSource(
                secret_ref=k8s.V1SecretEnvSource(name=js.MONGO_SECRET, optional=True)
            ),
        ],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "250m", "memory": "1536Mi"},
            limits={"memory": "2Gi"},
        ),
        # cùng nhãn với driver của submit.sh để scripts/demo-ui.sh spark mở được Spark UI (cổng 4040)
        labels={"spark-role": "driver", "app.kubernetes.io/part-of": "joblens"},
        get_logs=True,
        on_finish_action="delete_succeeded_pod",  # pod lỗi giữ lại để xem log
        startup_timeout_seconds=300,
    )


with DAG(
    dag_id="joblens_pipeline",
    description="bronze → silver (Spark) → gold (dbt/Trino) + bảo trì Iceberg",
    schedule="0 * * * *",
    start_date=datetime(2026, 10, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    # mining_full_refresh = True: enrich_jobs xử lý lại mọi tin (xem CHANGED_SINCE)
    params={"mining_full_refresh": False},
    tags=["joblens", "it4931"],
    doc_md=__doc__,
) as dag:
    silver = spark_task("silver_job_postings", "silver_job_postings", **js.HEAVY_MEMORY)

    history = spark_task("silver_job_history", "silver_job_history", **js.HEAVY_MEMORY)

    # kỹ năng + đãi ngộ bằng thư viện WM, phân tán bằng mapInPandas; tăng dần theo updated_ts của silver
    # bỏ trùng theo luật tinix/clean.py của WM (contract silver.job_dedup 0.2.0) – gold theo năm chỉ đếm tin đại diện;
    # tự bỏ qua khi silver không đổi từ lần trước
    dedup = spark_task("dedup_jobs", "dedup_jobs", **js.PYTHON_HEAVY_MEMORY)

    enrich = spark_task(
        "enrich_jobs",
        "enrich_jobs",
        ["--changed-since", CHANGED_SINCE],
        **js.PYTHON_HEAVY_MEMORY,
    )

    gold = KubernetesPodOperator(
        task_id="dbt_build_gold",
        name="joblens-dbt-build",
        namespace=js.NAMESPACE,
        image=DBT_IMAGE,
        image_pull_policy="IfNotPresent",
        arguments=["build"],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"},
            limits={"memory": "768Mi"},
        ),
        labels={"app.kubernetes.io/part-of": "joblens"},
        get_logs=True,
        on_finish_action="delete_succeeded_pod",
        startup_timeout_seconds=300,
        # Trino một node (máy dev) có lúc khởi động lại giữa dbt build khi đọc ~600 nghìn tin Tinix → các model sau
        # báo "Connection refused". Model gold là bảng dựng lại / tăng dần có khóa nên chạy lại an toàn: thử lại 3
        # lần, cách 3 phút (Trino lên lại ~1–2 phút). Lần 11/12/2026: try 4 mới xanh khi chỉ có 1 lần thử lại.
        retries=3,
        retry_delay=timedelta(minutes=3),
    )

    quality = spark_task("gx_validate_silver", "gx_silver")

    analytics = spark_task("spark_analytics", "analytics_spark", **js.HEAVY_MEMORY)

    maintenance = spark_task("iceberg_maintenance", "maintenance_iceberg")

    # Tuần tự hết: dbt (Trino) chạy song song spark_analytics thì Trino ngừng phản hồi giữa lúc gold đọc ~600 nghìn tin
    # Tinix (dbt_build_gold "Connection refused" 2026-12-09) – máy dev không dư RAM cho Trino và một job Spark cùng lúc.
    silver >> history >> quality >> dedup >> enrich >> gold >> analytics >> maintenance
