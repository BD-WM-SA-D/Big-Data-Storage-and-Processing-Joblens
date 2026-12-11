"""Kiểm thử DAG Airflow joblens_pipeline và lệnh spark-submit do task sinh ra (airflow/dags/)."""

from __future__ import annotations

import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[1]
DAGS = ROOT / "airflow" / "dags"
sys.path.insert(0, str(DAGS))
import joblens_spark as js  # noqa: E402


def test_spark_submit_is_client_mode_in_compute():
    s = js.spark_submit_script("silver_job_postings")
    assert (
        "--deploy-mode client" in s and "k8s://https://kubernetes.default.svc:443" in s
    )
    assert '"spark.kubernetes.namespace=compute"' in s
    assert '"spark.driver.host=${POD_IP}"' in s  # executor gọi ngược về pod driver
    assert (
        '"spark.kubernetes.driver.pod.name=${POD_NAME}"' in s
    )  # executor bị xóa theo pod driver
    assert s.rstrip().endswith("/opt/joblens/silver_job_postings.py")
    # khóa S3 không nằm trong lệnh – executor đọc từ Secret
    assert "secretKeyRef.AWS_SECRET_ACCESS_KEY=joblens-s3:AWS_SECRET_ACCESS_KEY" in s
    assert not re.search(r"AWS_SECRET_ACCESS_KEY=\$", s)


def test_spark_submit_quotes_job_args_and_rejects_bad_job():
    s = js.spark_submit_script(
        "maintenance_iceberg", ["--tables", "bronze.jobs_raw; rm -rf /"]
    )
    assert "'bronze.jobs_raw; rm -rf /'" in s
    with pytest.raises(ValueError):
        js.spark_submit_script("silver; rm -rf /")


@pytest.mark.skipif(shutil.which("bash") is None, reason="cần bash")
def test_spark_submit_script_is_valid_bash():
    s = js.spark_submit_script("silver_job_postings", ["--full"])
    subprocess.run(["bash", "-n", "-c", s], check=True)


@pytest.mark.skipif(shutil.which("bash") is None, reason="cần bash")
@pytest.mark.parametrize("executors,expect", [("0", "local[2]"), ("2", "k8s://")])
def test_executors_variable_picks_local_or_k8s(tmp_path, executors, expect):
    # thay spark-submit bằng script in tham số để xem nhánh nào được chạy
    fake = tmp_path / "spark-submit"
    fake.write_text('#!/usr/bin/env bash\nprintf "%s\\n" "$@"\n')
    fake.chmod(0o755)
    s = js.spark_submit_script("silver_job_postings", ["--full"]).replace(
        js.SPARK_SUBMIT, str(fake)
    )
    env = {
        "PATH": "/usr/bin:/bin",
        "JOBLENS_SPARK_EXECUTORS": executors,
        "POD_IP": "10.0.0.1",
        "POD_NAME": "p",
        "JOBLENS_SPARK_IMAGE": "img",
        "JOBLENS_S3_REGION": "us-east-1",
        **js.CLUSTER_ENV,
    }
    out = subprocess.run(
        ["bash", "-c", s], env=env, capture_output=True, text=True, check=True
    ).stdout
    assert expect in out and out.rstrip().endswith("--full")
    if executors != "0":
        assert "spark.executor.instances=2" in out


def test_dag_jobs_exist_in_spark_image():
    src = (DAGS / "joblens_pipeline.py").read_text(encoding="utf-8")
    jobs = re.findall(r'spark_task\(\s*"[a-z_]+",\s*"([a-z_]+)"', src)
    assert set(jobs) == {
        "silver_job_postings",
        "silver_job_history",
        "gx_silver",
        "dedup_jobs",
        "enrich_jobs",
        "analytics_spark",
        "maintenance_iceberg",
    }
    for job in jobs:
        assert (ROOT / "spark-jobs" / f"{job}.py").exists()


def test_every_dag_file_is_mounted_by_helm_values():
    values = yaml.safe_load(
        (ROOT / "deploy" / "airflow" / "values.yaml").read_text(encoding="utf-8")
    )
    mounted = {
        m["subPath"] for m in values["volumeMounts"] if m["name"] == "joblens-dags"
    }
    assert mounted == {p.name for p in DAGS.glob("*.py")}


def test_dag_parses_with_airflow():
    pytest.importorskip("airflow.providers.cncf.kubernetes")
    from airflow.dag_processing.dagbag import DagBag

    bag = DagBag(dag_folder=str(DAGS))
    assert bag.import_errors == {}
    dag = bag.dags["joblens_pipeline"]
    assert dag.task_dict["silver_job_postings"].downstream_task_ids == {
        "silver_job_history"
    }
    assert dag.task_dict["silver_job_history"].downstream_task_ids == {
        "gx_validate_silver"
    }
    assert dag.task_dict["gx_validate_silver"].downstream_task_ids == {"dedup_jobs"}
    assert dag.task_dict["dedup_jobs"].downstream_task_ids == {"enrich_jobs"}
    assert dag.task_dict["enrich_jobs"].downstream_task_ids == {
        "dbt_build_gold",
        "spark_analytics",
    }
    assert dag.task_dict["spark_analytics"].downstream_task_ids == {
        "iceberg_maintenance"
    }
    assert dag.max_active_runs == 1 and not dag.catchup
    for t in dag.tasks:
        assert t.namespace == "compute"
        assert (
            "var.value.joblens_" in t.image
        )  # tag image lấy từ Airflow Variable, không cứng trong DAG


def test_wm_batch_images_replaced_by_enrich_jobs():
    """WM gỡ image batch (PR #9, 06/12/2026): DAG không còn task mining_*, kỹ năng/đãi ngộ do enrich_jobs (Spark, thư
    viện WM ghim commit) tính tăng dần theo updated_ts; trigger với mining_full_refresh để chạy lại mọi tin."""
    src = (DAGS / "joblens_pipeline.py").read_text(encoding="utf-8")
    assert "mining_task(" not in src and "ShortCircuitOperator" not in src
    assert re.search(
        r'spark_task\("dedup_jobs", "dedup_jobs", \*\*js.PYTHON_HEAVY_MEMORY\)', src
    )
    assert re.search(
        r'spark_task\(\s*"enrich_jobs",\s*"enrich_jobs",\s*\["--changed-since", CHANGED_SINCE\]',
        src,
    )
    assert "CHANGED_SINCE = js.CHANGED_SINCE" in src
    assert "**js.PYTHON_HEAVY_MEMORY" in src
    assert 'params={"mining_full_refresh": False}' in src


@pytest.mark.parametrize(
    "full_refresh,has_prev,expected",
    [
        (True, True, ""),
        (False, True, "2026-12-08T16:00:00+00:00"),
        (False, False, ""),
    ],
)
def test_changed_since_survives_shell_quoting(full_refresh, has_prev, expected):
    """Lỗi 2026-12-08: template có nháy đơn, shlex.quote (trước khi Airflow render) làm chuỗi rỗng thành '""' →
    enrich_jobs gọi to_timestamp('""') và hỏng. Render như Airflow (StrictUndefined) rồi cho bash đọc tham số."""
    from datetime import datetime, timezone

    import jinja2

    if not shutil.which("bash"):
        pytest.skip("cần bash")
    script = js.spark_submit_script(
        "enrich_jobs", ["--changed-since", js.CHANGED_SINCE]
    )
    line = next(ln for ln in script.splitlines() if js.CHANGED_SINCE[:10] in ln)
    prev = datetime(2026, 12, 8, 16, 0, tzinfo=timezone.utc) if has_prev else None
    rendered = (
        jinja2.Environment(undefined=jinja2.StrictUndefined)
        .from_string(line.strip().rstrip("\\").strip())
        .render(
            params={"mining_full_refresh": full_refresh}, prev_start_date_success=prev
        )
    )
    out = subprocess.run(
        ["bash", "-c", f"printf '[%s]' {rendered}"], capture_output=True, text=True
    )
    assert out.stdout == f"[{expected}]"


def test_heavy_tasks_get_memory_overhead():
    s = js.spark_submit_script("enrich_jobs", **js.PYTHON_HEAVY_MEMORY)
    assert (
        '"spark.executor.memoryOverhead=2g"' in s and '"spark.executor.memory=1g"' in s
    )
    assert "memoryOverhead" not in js.spark_submit_script("gx_silver")


def test_dbt_build_gold_retries_while_trino_restarts():
    """Trino một node có lúc khởi động lại giữa dbt build (11/12/2026) – dbt phải tự thử lại sau khi Trino lên lại."""
    src = (DAGS / "joblens_pipeline.py").read_text(encoding="utf-8")
    block = src[src.index('task_id="dbt_build_gold"') :].split(")\n", 1)[0]
    assert "retries=3" in block and "retry_delay=timedelta(minutes=3)" in block
