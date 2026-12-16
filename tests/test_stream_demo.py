"""stream_demo.py gọi đúng start() của ba job riêng – không có logic streaming thứ hai."""

from __future__ import annotations

import inspect
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "spark-jobs"))

import bronze_jobs  # noqa: E402
import stream_demo  # noqa: E402
import stream_job_alerts  # noqa: E402
import stream_province_windows  # noqa: E402


def test_each_job_exposes_start_and_main_uses_it():
    for mod in (bronze_jobs, stream_province_windows, stream_job_alerts):
        assert "spark" in inspect.signature(mod.start).parameters
        assert "start(" in inspect.getsource(mod.main)


def test_demo_runs_three_named_queries():
    src = inspect.getsource(stream_demo.main)
    for call in (
        "bronze_jobs.start(",
        "stream_province_windows.start(",
        "stream_job_alerts.start(",
    ):
        assert call in src
    # bronze giữ checkpoint chính (exactly-once vào bảng bronze); hai truy vấn còn lại theo hậu tố của buổi demo
    assert "province_windows_demo_" in src and "job_alerts_demo_" in src
