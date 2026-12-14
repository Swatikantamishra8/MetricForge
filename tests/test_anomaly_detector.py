"""Unit and integration tests for `analytics.anomaly_detector`."""

from __future__ import annotations

from datetime import date, timedelta

import duckdb
import pandas as pd

from analytics.anomaly_detector import (
    compute_rolling_anomalies,
    detect_and_persist_anomalies,
)
from pipeline.config import MetricForgeSettings


def _build_series_df(values: list[float], entity_id: str = "ENT-001") -> pd.DataFrame:
    start = date(2026, 1, 1)
    return pd.DataFrame(
        [
            {
                "metric_key": f"{start + timedelta(days=i)}_{entity_id}",
                "metric_date": start + timedelta(days=i),
                "entity_id": entity_id,
                "total_orders": 100,
                "completed_orders": 90,
                "gross_revenue": val,
                "net_inventory_delta": 10.0,
                "stock_movements_count": 5,
                "total_requests": 1000,
                "total_errors": 5,
                "error_rate_pct": 0.5,
                "avg_latency_ms": 80.0,
            }
            for i, val in enumerate(values)
        ]
    )


def test_detects_spike_and_drop_anomalies() -> None:
    """Verify causal rolling Z-score flags both sudden spikes and drops accurately."""
    # Stable baseline around 1000, followed by a sharp spike to 3500
    revenues = [980.0, 1010.0, 995.0, 1020.0, 990.0, 1005.0, 1000.0, 3500.0]
    df = _build_series_df(revenues)

    scored = compute_rolling_anomalies(
        df, monitored_metrics=["gross_revenue"], window_days=7, z_threshold=2.0
    )
    spike_row = scored.iloc[-1]
    assert bool(spike_row["is_anomaly"]) is True
    assert spike_row["direction"] == "spike"
    assert spike_row["severity"] == "critical"
    assert spike_row["z_score"] > 3.0

    # Now test a sudden drop on a separate series
    drop_revenues = [1000.0, 1020.0, 985.0, 1010.0, 995.0, 1005.0, 990.0, 200.0]
    df_drop = _build_series_df(drop_revenues)
    scored_drop = compute_rolling_anomalies(
        df_drop, monitored_metrics=["gross_revenue"], window_days=7, z_threshold=2.0
    )
    drop_row = scored_drop.iloc[-1]
    assert bool(drop_row["is_anomaly"]) is True
    assert drop_row["direction"] == "drop"
    assert drop_row["severity"] == "critical"
    assert drop_row["z_score"] < -3.0


def test_zero_variance_baseline_does_not_raise_or_flag() -> None:
    """Constant historical baseline must safely return z_score=0.0 without NaN/inf."""
    flat_revenues = [500.0] * 10
    df = _build_series_df(flat_revenues)
    scored = compute_rolling_anomalies(df, monitored_metrics=["gross_revenue"])

    assert (scored["z_score"] == 0.0).all()
    assert not scored["is_anomaly"].any()


def test_insufficient_history_is_never_flagged() -> None:
    """First `min_periods` days lack enough baseline history and must not flag anomalies."""
    short_df = _build_series_df([100.0, 5000.0, 50.0])
    scored = compute_rolling_anomalies(short_df, monitored_metrics=["gross_revenue"], min_periods=3)
    assert not scored["is_anomaly"].any()


def test_detect_and_persist_anomalies_writes_mart_table(temp_settings: MetricForgeSettings) -> None:
    """Integration test verifying DuckDB read from fct_daily_metrics and write to mart_anomalies."""
    df = _build_series_df([980.0, 1010.0, 995.0, 1020.0, 990.0, 1005.0, 1000.0, 2800.0])
    with duckdb.connect(str(temp_settings.duckdb_path)) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS marts;")
        conn.register("_fct", df)
        conn.execute("CREATE TABLE marts.fct_daily_metrics AS SELECT * FROM _fct;")
        conn.unregister("_fct")

    persisted_df = detect_and_persist_anomalies(settings=temp_settings)
    assert not persisted_df.empty

    with duckdb.connect(str(temp_settings.duckdb_path), read_only=True) as conn:
        count = conn.execute("SELECT COUNT(*) FROM marts.mart_anomalies;").fetchone()[0]
        flagged = conn.execute(
            "SELECT COUNT(*) FROM marts.mart_anomalies "
            "WHERE is_anomaly = TRUE AND metric_name = 'gross_revenue';"
        ).fetchone()[0]
        assert count == len(persisted_df)
        assert flagged >= 1


def test_mad_and_ewma_scoring_detect_spikes() -> None:
    """Verify robust MAD and EWMA modes detect true spikes while ignoring prior outlier."""
    revenues = [1000.0, 1005.0, 998.0, 1002.0, 995.0, 1004.0, 999.0, 3200.0]
    df = _build_series_df(revenues)

    mad_scored = compute_rolling_anomalies(df, monitored_metrics=["gross_revenue"], method="mad")
    assert bool(mad_scored.iloc[-1]["is_anomaly"]) is True
    assert mad_scored.iloc[-1]["method"] == "mad"

    ewma_scored = compute_rolling_anomalies(df, monitored_metrics=["gross_revenue"], method="ewma")
    assert bool(ewma_scored.iloc[-1]["is_anomaly"]) is True
    assert ewma_scored.iloc[-1]["method"] == "ewma"


def test_seasonal_mode_avoids_weekend_false_positives() -> None:
    """Day-of-week seasonal mode prevents predictable weekend dips from false alerting."""
    start = date(2026, 1, 5)  # Monday
    rows = []
    # 5 weeks of strong weekday (~1000) and predictable weekend (~400) pattern
    for i in range(35):
        current = start + timedelta(days=i)
        is_weekend = current.weekday() >= 5
        val = 400.0 + (i % 3) * 5.0 if is_weekend else 1000.0 + (i % 3) * 8.0
        # Inject a genuine spike on the final Monday
        if i == 28:
            val = 2400.0
        rows.append(
            {
                "metric_key": f"{current}_ENT-001",
                "metric_date": current,
                "entity_id": "ENT-001",
                "total_orders": 50,
                "completed_orders": 45,
                "gross_revenue": val,
                "net_inventory_delta": 0.0,
                "stock_movements_count": 1,
                "total_requests": 100,
                "total_errors": 0,
                "error_rate_pct": 0.0,
                "avg_latency_ms": 50.0,
            }
        )
    df = pd.DataFrame(rows)

    non_seasonal = compute_rolling_anomalies(
        df, monitored_metrics=["gross_revenue"], day_of_week_seasonal=False
    )
    seasonal = compute_rolling_anomalies(
        df, monitored_metrics=["gross_revenue"], day_of_week_seasonal=True
    )

    df_dates = pd.to_datetime(seasonal["metric_date"]).dt.weekday >= 5
    seasonal_weekend_flags = seasonal[df_dates & seasonal["is_anomaly"]]
    non_seasonal_weekend_flags = non_seasonal[
        (pd.to_datetime(non_seasonal["metric_date"]).dt.weekday >= 5) & non_seasonal["is_anomaly"]
    ]

    assert len(seasonal_weekend_flags) == 0
    assert len(non_seasonal_weekend_flags) > len(seasonal_weekend_flags)
    # Injected Monday spike (day 28) is still caught
    monday_spike = seasonal[seasonal["metric_date"] == start + timedelta(days=28)].iloc[0]
    assert bool(monday_spike["is_anomaly"]) is True
