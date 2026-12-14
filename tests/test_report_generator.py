"""Tests for executive PDF report generation."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import duckdb
import pandas as pd

from analytics.report_generator import build_executive_pdf_bytes, generate_executive_pdf
from pipeline.config import MetricForgeSettings


def test_build_executive_pdf_bytes_valid_pdf_header() -> None:
    """Verify PDF byte generation succeeds with populated and empty DataFrames."""
    metrics = pd.DataFrame(
        [
            {
                "metric_date": date(2026, 3, 1),
                "entity_id": "ENT-001",
                "region": "NA",
                "gross_revenue": 12500.0,
                "total_orders": 110,
                "net_inventory_delta": 35.0,
                "error_rate_pct": 0.4,
                "avg_latency_ms": 75.0,
            }
        ]
    )
    anomalies = pd.DataFrame(
        [
            {
                "metric_date": date(2026, 3, 1),
                "entity_id": "ENT-001",
                "metric_name": "gross_revenue",
                "metric_value": 12500.0,
                "z_score": 3.4,
                "severity": "critical",
                "is_anomaly": True,
            }
        ]
    )
    pdf_bytes = build_executive_pdf_bytes(metrics, anomalies)
    assert pdf_bytes.startswith(b"%PDF-")
    assert len(pdf_bytes) > 500

    empty_bytes = build_executive_pdf_bytes(metrics.iloc[0:0], anomalies.iloc[0:0])
    assert empty_bytes.startswith(b"%PDF-")


def test_generate_executive_pdf_from_duckdb(
    temp_settings: MetricForgeSettings, tmp_path: Path
) -> None:
    """Verify CLI/function PDF export from DuckDB marts."""
    with duckdb.connect(str(temp_settings.duckdb_path)) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS marts;")
        conn.execute(
            "CREATE TABLE marts.dim_entities AS SELECT 'ENT-001' AS entity_id, 'NA' AS region;"
        )
        conn.execute(
            """
            CREATE TABLE marts.fct_daily_metrics AS
            SELECT DATE '2026-03-01' AS metric_date, 'ENT-001' AS entity_id,
                   1000.0 AS gross_revenue, 10 AS total_orders,
                   5.0 AS net_inventory_delta, 0.2 AS error_rate_pct, 50.0 AS avg_latency_ms;
            """
        )
        conn.execute(
            """
            CREATE TABLE marts.mart_anomalies AS
            SELECT DATE '2026-03-01' AS metric_date, 'ENT-001' AS entity_id,
                   'gross_revenue' AS metric_name, 1000.0 AS metric_value,
                   0.0 AS z_score, 'normal' AS severity, FALSE AS is_anomaly;
            """
        )

    out_pdf = tmp_path / "out" / "executive.pdf"
    written = generate_executive_pdf(out_pdf, settings=temp_settings)
    assert written.exists()
    assert written.read_bytes().startswith(b"%PDF-")
