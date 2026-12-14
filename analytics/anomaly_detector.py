"""Rolling statistical anomaly detection for MetricForge.

Computes causal rolling baselines and anomaly scores (`zscore`, `mad`, or `ewma`,
with optional day-of-week seasonal grouping) on `marts.fct_daily_metrics` and
persists flagged anomalies into `marts.mart_anomalies`.
"""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Literal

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

DetectionMethod = Literal["zscore", "mad", "ewma"]

DEFAULT_MONITORED_METRICS: tuple[str, ...] = (
    "gross_revenue",
    "total_orders",
    "net_inventory_delta",
    "error_rate_pct",
    "avg_latency_ms",
)


def _rolling_mad(series: pd.Series, window_days: int, min_periods: int) -> pd.Series:
    """Compute scaled rolling Median Absolute Deviation (1.4826 * median(|x - med|))."""

    def _mad_fn(values: np.ndarray) -> float:
        med = np.median(values)
        return float(1.4826 * np.median(np.abs(values - med)))

    return series.rolling(window=window_days, min_periods=min_periods).apply(_mad_fn, raw=True)


def _compute_baseline_and_spread(
    series: pd.Series,
    group_keys: list[pd.Series],
    method: DetectionMethod,
    window_days: int,
    min_periods: int,
) -> tuple[pd.Series, pd.Series]:
    """Compute causal baseline center and spread per entity (or entity + weekday)."""
    shifted = series.groupby(group_keys, sort=False).shift(1)

    if method == "zscore":
        center = shifted.groupby(group_keys, sort=False).transform(
            lambda s: s.rolling(window=window_days, min_periods=min_periods).mean()
        )
        spread = shifted.groupby(group_keys, sort=False).transform(
            lambda s: s.rolling(window=window_days, min_periods=min_periods).std(ddof=1)
        )
    elif method == "mad":
        center = shifted.groupby(group_keys, sort=False).transform(
            lambda s: s.rolling(window=window_days, min_periods=min_periods).median()
        )
        spread = shifted.groupby(group_keys, sort=False).transform(
            lambda s: _rolling_mad(s, window_days=window_days, min_periods=min_periods)
        )
    elif method == "ewma":
        center = shifted.groupby(group_keys, sort=False).transform(
            lambda s: s.ewm(span=window_days, min_periods=min_periods).mean()
        )
        spread = shifted.groupby(group_keys, sort=False).transform(
            lambda s: s.ewm(span=window_days, min_periods=min_periods).std()
        )
    else:
        raise ValueError(f"Unsupported anomaly detection method: {method!r}")

    return center, spread


def compute_rolling_anomalies(
    metrics_df: pd.DataFrame,
    monitored_metrics: tuple[str, ...] | list[str] = DEFAULT_MONITORED_METRICS,
    window_days: int = 7,
    z_threshold: float = 2.0,
    min_periods: int = 3,
    method: DetectionMethod = "zscore",
    day_of_week_seasonal: bool = False,
) -> pd.DataFrame:
    """Compute causal rolling baselines and anomaly scores per entity and metric."""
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
        "method",
        "day_of_week_seasonal",
        "detected_at",
    ]
    if metrics_df.empty:
        return pd.DataFrame(columns=output_columns)

    df = metrics_df.copy()
    df["metric_date"] = pd.to_datetime(df["metric_date"]).dt.date
    df = df.sort_values(["entity_id", "metric_date"]).reset_index(drop=True)
    weekday_series = pd.to_datetime(df["metric_date"]).dt.weekday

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

        group_keys = (
            [series_df["entity_id"], weekday_series]
            if day_of_week_seasonal
            else [series_df["entity_id"]]
        )
        center, spread = _compute_baseline_and_spread(
            series_df["metric_value"],
            group_keys=group_keys,
            method=method,
            window_days=window_days,
            min_periods=min_periods,
        )

        valid_spread = spread.notna() & (spread > 1e-9) & center.notna()
        z_scores = np.where(
            valid_spread,
            (series_df["metric_value"] - center) / spread,
            0.0,
        )
        z_scores = np.round(z_scores, 4)

        is_anomaly = valid_spread.to_numpy() & (np.abs(z_scores) >= z_threshold)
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
        series_df["rolling_mean_7d"] = np.round(center, 4)
        series_df["rolling_std_7d"] = np.round(spread, 4)
        series_df["z_score"] = z_scores
        series_df["direction"] = direction
        series_df["severity"] = severity
        series_df["is_anomaly"] = is_anomaly
        series_df["method"] = method
        series_df["day_of_week_seasonal"] = day_of_week_seasonal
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
    method: DetectionMethod | None = None,
    day_of_week_seasonal: bool = False,
    tenant: str | None = None,
) -> pd.DataFrame:
    """Read `marts.fct_daily_metrics`, score anomalies, and write `marts.mart_anomalies`."""
    cfg = settings or get_settings()
    duckdb_path = cfg.resolve_duckdb_path(tenant)
    win = window_days if window_days is not None else cfg.anomaly_window_days
    thresh = z_threshold if z_threshold is not None else cfg.anomaly_z_threshold
    active_method: DetectionMethod = method or cfg.anomaly_method
    monitored = tuple(metrics) if metrics else DEFAULT_MONITORED_METRICS

    if not duckdb_path.exists():
        raise FileNotFoundError(
            f"DuckDB database not found at {duckdb_path}. Run ELT and dbt models first."
        )

    with duckdb.connect(str(duckdb_path)) as conn:
        fct_df = conn.execute("SELECT * FROM marts.fct_daily_metrics;").fetchdf()
        anomalies_df = compute_rolling_anomalies(
            fct_df,
            monitored_metrics=monitored,
            window_days=win,
            z_threshold=thresh,
            method=active_method,
            day_of_week_seasonal=day_of_week_seasonal,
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
        "Evaluated %d metric-day series points (method=%s, seasonal=%s, window=%dd, z>=%.2f). "
        "Flagged %d anomalies (%d critical, %d warning).",
        len(anomalies_df),
        active_method,
        day_of_week_seasonal,
        win,
        thresh,
        len(flagged),
        critical_count,
        warning_count,
    )
    return anomalies_df


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run MetricForge rolling statistical anomaly detection."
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
        help="Absolute score threshold to flag anomalies (default: 2.0).",
    )
    parser.add_argument(
        "--method",
        choices=["zscore", "mad", "ewma"],
        default=None,
        help="Statistical scoring method (default: zscore).",
    )
    parser.add_argument(
        "--day-of-week-seasonal",
        action="store_true",
        help="Group rolling baselines by day-of-week to prevent weekend false positives.",
    )
    parser.add_argument(
        "--tenant",
        default=None,
        help="Optional tenant workspace identifier.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    detect_and_persist_anomalies(
        window_days=args.window_days,
        z_threshold=args.z_threshold,
        method=args.method,
        day_of_week_seasonal=args.day_of_week_seasonal,
        tenant=args.tenant,
    )
