"""Rolling statistical anomaly detection for MetricForge.

Computes causal 7-day rolling averages, standard deviations, and Z-scores
on `marts.fct_daily_metrics` and persists flagged anomalies into `marts.mart_anomalies`.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import numpy as np
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("metricforge.anomaly")

DEFAULT_MONITORED_METRICS: tuple[str, ...] = (
    "gross_revenue",
    "total_orders",
    "net_inventory_delta",
    "error_rate_pct",
    "avg_latency_ms",
)


def compute_rolling_anomalies(
    metrics_df: pd.DataFrame,
    monitored_metrics: tuple[str, ...] | list[str] = DEFAULT_MONITORED_METRICS,
    window_days: int = 7,
    z_threshold: float = 2.0,
    min_periods: int = 3,
) -> pd.DataFrame:
    """Compute causal rolling baselines and Z-score anomalies per entity and metric."""
    output_columns = [
        "anomaly_id",
        "metric_date",
        "entity_id",
        "metric_name",
        "metric_value",
        "rolling_mean_7d",
        "rolling_std_7d",
        "z_score",
        "direction",
        "severity",
        "is_anomaly",
        "detected_at",
    ]
    if metrics_df.empty:
        return pd.DataFrame(columns=output_columns)

    df = metrics_df.copy()
    df["metric_date"] = pd.to_datetime(df["metric_date"]).dt.date
    df = df.sort_values(["entity_id", "metric_date"]).reset_index(drop=True)

    detected_at = datetime.now(timezone.utc)
    frames: list[pd.DataFrame] = []

    for metric_name in monitored_metrics:
        if metric_name not in df.columns:
            logger.warning("Metric '%s' not found in fct_daily_metrics; skipping.", metric_name)
            continue

        series_df = df[["metric_date", "entity_id", metric_name]].rename(
            columns={metric_name: "metric_value"}
        )
        series_df["metric_value"] = pd.to_numeric(series_df["metric_value"], errors="coerce")

        grouped = series_df.groupby("entity_id", sort=False)["metric_value"]
        # Causal window: shift(1) excludes current day so a spike does not inflate its own baseline
        shifted = grouped.shift(1)
        rolling_mean = shifted.groupby(series_df["entity_id"]).transform(
            lambda s: s.rolling(window=window_days, min_periods=min_periods).mean()
        )
        rolling_std = shifted.groupby(series_df["entity_id"]).transform(
            lambda s: s.rolling(window=window_days, min_periods=min_periods).std(ddof=1)
        )

        valid_std = rolling_std.notna() & (rolling_std > 1e-9) & rolling_mean.notna()
        z_scores = np.where(
            valid_std,
            (series_df["metric_value"] - rolling_mean) / rolling_std,
            0.0,
        )
        z_scores = np.round(z_scores, 4)

        is_anomaly = valid_std.to_numpy() & (np.abs(z_scores) >= z_threshold)
        direction = np.where(
            ~is_anomaly,
            "normal",
            np.where(z_scores > 0, "spike", "drop"),
        )
        severity = np.where(
            ~is_anomaly,
            "normal",
            np.where(np.abs(z_scores) >= 3.0, "critical", "warning"),
        )

        series_df["metric_name"] = metric_name
        series_df["rolling_mean_7d"] = np.round(rolling_mean, 4)
        series_df["rolling_std_7d"] = np.round(rolling_std, 4)
        series_df["z_score"] = z_scores
        series_df["direction"] = direction
        series_df["severity"] = severity
        series_df["is_anomaly"] = is_anomaly
        series_df["detected_at"] = detected_at
        series_df["anomaly_id"] = (
            series_df["metric_date"].astype(str)
            + "_"
            + series_df["entity_id"].astype(str)
            + "_"
            + metric_name
        )

        frames.append(series_df[output_columns])

    if not frames:
        return pd.DataFrame(columns=output_columns)

    result = pd.concat(frames, ignore_index=True)
    return result.sort_values(["metric_date", "entity_id", "metric_name"]).reset_index(drop=True)


def detect_and_persist_anomalies(
    settings: MetricForgeSettings | None = None,
    window_days: int | None = None,
    z_threshold: float | None = None,
    metrics: list[str] | None = None,
) -> pd.DataFrame:
    """Read `marts.fct_daily_metrics`, score anomalies, and write `marts.mart_anomalies`."""
    cfg = settings or get_settings()
    win = window_days if window_days is not None else cfg.anomaly_window_days
    thresh = z_threshold if z_threshold is not None else cfg.anomaly_z_threshold
    monitored = tuple(metrics) if metrics else DEFAULT_MONITORED_METRICS

    if not cfg.duckdb_path.exists():
        raise FileNotFoundError(
            f"DuckDB database not found at {cfg.duckdb_path}. Run ELT and dbt models first."
        )

    with duckdb.connect(str(cfg.duckdb_path)) as conn:
        fct_df = conn.execute("SELECT * FROM marts.fct_daily_metrics;").fetchdf()
        anomalies_df = compute_rolling_anomalies(
            fct_df,
            monitored_metrics=monitored,
            window_days=win,
            z_threshold=thresh,
        )

        conn.execute("CREATE SCHEMA IF NOT EXISTS marts;")
        conn.register("_anomalies_stage", anomalies_df)
        try:
            conn.begin()
            conn.execute(
                "CREATE OR REPLACE TABLE marts.mart_anomalies AS SELECT * FROM _anomalies_stage;"
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.unregister("_anomalies_stage")

    flagged = anomalies_df[anomalies_df["is_anomaly"]]
    critical_count = int((flagged["severity"] == "critical").sum())
    warning_count = int((flagged["severity"] == "warning").sum())
    logger.info(
        "Evaluated %d metric-day series points (window=%dd, z>=%.2f). "
        "Flagged %d anomalies (%d critical, %d warning).",
        len(anomalies_df),
        win,
        thresh,
        len(flagged),
        critical_count,
        warning_count,
    )
    return anomalies_df


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run MetricForge rolling Z-score anomaly detection."
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=None,
        help="Rolling baseline window size in days (default: 7).",
    )
    parser.add_argument(
        "--z-threshold",
        type=float,
        default=None,
        help="Absolute Z-score threshold to flag anomalies (default: 2.0).",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    detect_and_persist_anomalies(
        window_days=args.window_days,
        z_threshold=args.z_threshold,
    )
