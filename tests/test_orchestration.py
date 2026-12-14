"""Syntax and structural validation tests for Airflow and Prefect orchestration templates."""

from __future__ import annotations

import ast
from pathlib import Path

from orchestration.airflow_dag import PIPELINE_TASKS
from orchestration.prefect_flow import metricforge_flow

ORCH_DIR = Path(__file__).resolve().parent.parent / "orchestration"


def test_orchestration_files_parse_cleanly() -> None:
    """Verify Airflow DAG and Prefect flow Python modules have valid AST syntax."""
    for filename in ("airflow_dag.py", "prefect_flow.py"):
        source = (ORCH_DIR / filename).read_text(encoding="utf-8")
        ast.parse(source)


def test_airflow_pipeline_task_sequence() -> None:
    task_ids = [t[0] for t in PIPELINE_TASKS]
    assert task_ids == ["extract_load", "dbt_run", "dbt_test", "anomaly_detect", "dispatch_alerts"]
    assert callable(metricforge_flow)
