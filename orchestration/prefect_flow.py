"""Prefect flow template for the MetricForge end-to-end ELT & alerting pipeline.

Install optional orchestration dependencies:
    pip install ".[orchestration]"
"""

from __future__ import annotations

import logging
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:
    from prefect import flow, task
except ImportError:  # pragma: no cover - allows dry-run / testing without prefect installed

    def task(*_args, **_kwargs):
        def decorator(fn):
            return fn

        return decorator

    def flow(*_args, **_kwargs):
        def decorator(fn):
            return fn

        return decorator


logger = logging.getLogger("metricforge.orchestration.prefect")


@task(retries=2, retry_delay_seconds=30)
def run_extract_load_task(source: str = "local", tenant: str | None = None) -> dict:
    from pipeline.extract_load import run_extract_load

    return run_extract_load(source=source, tenant=tenant)


@task(retries=1)
def run_dbt_task() -> None:
    for subcmd in ("run", "test"):
        subprocess.run(
            [
                sys.executable,
                "-m",
                "dbt.cli.main",
                subcmd,
                "--project-dir",
                "dbt_project",
                "--profiles-dir",
                "dbt_project",
            ],
            cwd=PROJECT_ROOT,
            check=True,
        )


@task(retries=1)
def run_anomaly_detection_task(
    method: str = "zscore",
    seasonal: bool = True,
    tenant: str | None = None,
) -> int:
    from analytics.anomaly_detector import detect_and_persist_anomalies

    df = detect_and_persist_anomalies(
        method=method,  # type: ignore[arg-type]
        day_of_week_seasonal=seasonal,
        tenant=tenant,
    )
    return int(df["is_anomaly"].sum())


@task(retries=1)
def dispatch_alerts_task(
    channel: str = "slack",
    dry_run: bool = True,
    tenant: str | None = None,
) -> dict:
    from analytics.alerts import dispatch_alerts

    return dispatch_alerts(
        channel=channel,  # type: ignore[arg-type]
        dry_run=dry_run,
        tenant=tenant,
    )


@flow(name="metricforge-daily-pipeline")
def metricforge_flow(
    source: str = "local",
    method: str = "zscore",
    seasonal: bool = True,
    alert_channel: str = "slack",
    alert_dry_run: bool = True,
    tenant: str | None = None,
) -> dict:
    """Execute MetricForge ELT -> dbt -> anomaly detection -> alert dispatch."""
    load_results = run_extract_load_task(source=source, tenant=tenant)
    run_dbt_task()
    anomaly_count = run_anomaly_detection_task(
        method=method,
        seasonal=seasonal,
        tenant=tenant,
    )
    alert_summary = dispatch_alerts_task(
        channel=alert_channel,
        dry_run=alert_dry_run,
        tenant=tenant,
    )
    logger.info(
        "Prefect flow completed (anomalies=%d, alerts=%s)",
        anomaly_count,
        alert_summary,
    )
    return {
        "tables_loaded": len(load_results),
        "anomalies_flagged": anomaly_count,
        "alerts": alert_summary,
    }


if __name__ == "__main__":
    metricforge_flow()
