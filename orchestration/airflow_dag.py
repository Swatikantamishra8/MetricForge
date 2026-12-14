"""Apache Airflow DAG template for the MetricForge end-to-end ELT & alerting pipeline.

Install optional orchestration dependencies:
    pip install ".[orchestration]"
"""

from __future__ import annotations

from datetime import datetime, timedelta

try:
    from airflow import DAG
    from airflow.operators.bash import BashOperator
except ImportError:  # pragma: no cover - optional runtime dependency
    DAG = None
    BashOperator = None

DEFAULT_ARGS = {
    "owner": "metricforge",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

PIPELINE_TASKS = [
    ("extract_load", "python pipeline/extract_load.py --json-summary"),
    ("dbt_run", "dbt run --project-dir dbt_project --profiles-dir dbt_project"),
    ("dbt_test", "dbt test --project-dir dbt_project --profiles-dir dbt_project"),
    ("anomaly_detect", "python analytics/anomaly_detector.py --day-of-week-seasonal"),
    ("dispatch_alerts", "python analytics/alerts.py --channel slack --severity critical"),
]


def build_metricforge_dag():
    """Construct and return the MetricForge Airflow DAG."""
    if DAG is None or BashOperator is None:
        raise ImportError(
            "apache-airflow is not installed. Run `pip install '.[orchestration]'` first."
        )

    with DAG(
        dag_id="metricforge_daily_elt",
        default_args=DEFAULT_ARGS,
        description="Daily MetricForge ELT -> dbt -> Anomaly Detection -> Alerts",
        schedule="@daily",
        start_date=datetime(2026, 1, 1),
        catchup=False,
        tags=["metricforge", "elt", "duckdb", "dbt"],
    ) as dag:
        previous = None
        for task_id, command in PIPELINE_TASKS:
            operator = BashOperator(task_id=task_id, bash_command=command)
            if previous is not None:
                previous >> operator
            previous = operator
        return dag


if DAG is not None:  # pragma: no cover
    dag = build_metricforge_dag()
