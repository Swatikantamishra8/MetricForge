"""MetricForge Executive Analytics & Anomaly Dashboard.

Queries DuckDB (`data/metricforge.duckdb`) directly in read-only mode to render
executive KPIs, time-series trends with 7-day rolling baselines, anomaly alerts,
entity breakdowns, and CSV exports.
"""

from __future__ import annotations

import sys
from pathlib import Path

import duckdb
import pandas as pd
import plotly.graph_objects as go
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import get_settings  # noqa: E402

st.set_page_config(
    page_title="MetricForge | Executive Operations & Anomaly Hub",
    page_icon="📊",
    layout="wide",
    initial_sidebar_state="expanded",
)


@st.cache_data(ttl=60)
def load_warehouse_data(duckdb_path_str: str) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    """Load Star Schema marts and anomaly results from DuckDB."""
    with duckdb.connect(duckdb_path_str, read_only=True) as conn:
        entities_df = conn.execute("SELECT * FROM marts.dim_entities ORDER BY entity_id;").fetchdf()
        metrics_df = conn.execute(
            """
            SELECT
                f.*,
                e.entity_name,
                e.entity_type,
                e.region,
                e.segment
            FROM marts.fct_daily_metrics f
            LEFT JOIN marts.dim_entities e ON f.entity_id = e.entity_id
            ORDER BY f.metric_date ASC, f.entity_id ASC;
            """
        ).fetchdf()
        anomalies_df = conn.execute(
            """
            SELECT
                a.*,
                e.entity_name,
                e.region
            FROM marts.mart_anomalies a
            LEFT JOIN marts.dim_entities e ON a.entity_id = e.entity_id
            ORDER BY a.metric_date DESC, ABS(a.z_score) DESC;
            """
        ).fetchdf()

    metrics_df["metric_date"] = pd.to_datetime(metrics_df["metric_date"]).dt.date
    anomalies_df["metric_date"] = pd.to_datetime(anomalies_df["metric_date"]).dt.date
    return entities_df, metrics_df, anomalies_df


def _compute_recent_delta(
    df: pd.DataFrame, col: str, agg: str = "sum"
) -> tuple[float, float | None]:
    """Compute aggregate value and last-7-days vs prior-7-days percentage delta."""
    if df.empty:
        return 0.0, None

    total_val = float(df[col].sum()) if agg == "sum" else float(df[col].mean())
    daily = df.groupby("metric_date", as_index=False)[col].agg(agg).sort_values("metric_date")
    if len(daily) < 14:
        return total_val, None

    recent = float(daily.tail(7)[col].mean())
    prior = float(daily.iloc[-14:-7][col].mean())
    if abs(prior) < 1e-9:
        return total_val, None
    delta_pct = ((recent - prior) / abs(prior)) * 100.0
    return total_val, delta_pct


def main() -> None:
    cfg = get_settings()
    st.title("📊 MetricForge — Operational Analytics & Anomaly Hub")
    st.caption("Self-hosted ELT & BI powered by DuckDB, dbt-core, and Z-score anomaly detection.")

    if not cfg.duckdb_path.exists():
        st.error(
            f"DuckDB warehouse not found at `{cfg.duckdb_path}`. "
            "Run the pipeline first to generate and transform data:"
        )
        st.code(
            "python scripts/seed_data.py --source local\n"
            "python pipeline/extract_load.py --source local\n"
            "dbt run --project-dir dbt_project --profiles-dir dbt_project\n"
            "python analytics/anomaly_detector.py",
            language="bash",
        )
        return

    try:
        entities_df, metrics_df, anomalies_df = load_warehouse_data(str(cfg.duckdb_path))
    except Exception as exc:
        st.error(f"Failed to query DuckDB marts: {exc}")
        return

    if metrics_df.empty:
        st.warning("No rows available in `marts.fct_daily_metrics`.")
        return

    # --- Sidebar Filters ---
    st.sidebar.header("Filters & Controls")
    min_date = metrics_df["metric_date"].min()
    max_date = metrics_df["metric_date"].max()
    date_range = st.sidebar.date_input(
        "Date Range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )
    if isinstance(date_range, tuple) and len(date_range) == 2:
        start_date, end_date = date_range
    else:
        start_date, end_date = min_date, max_date

    all_regions = sorted(entities_df["region"].dropna().unique().tolist())
    selected_regions = st.sidebar.multiselect("Regions", options=all_regions, default=all_regions)

    available_entities = entities_df[entities_df["region"].isin(selected_regions)]
    entity_options = available_entities["entity_name"].tolist()
    selected_entity_names = st.sidebar.multiselect(
        "Business Entities",
        options=entity_options,
        default=entity_options,
    )

    monitored_metric = st.sidebar.selectbox(
        "Deep-Dive Metric (with 7D Baseline)",
        options=[
            "gross_revenue",
            "total_orders",
            "net_inventory_delta",
            "error_rate_pct",
            "avg_latency_ms",
        ],
        index=0,
    )

    severity_filter = st.sidebar.multiselect(
        "Anomaly Severity",
        options=["critical", "warning"],
        default=["critical", "warning"],
    )

    if st.sidebar.button("🔄 Refresh Warehouse Cache"):
        load_warehouse_data.clear()
        st.rerun()

    # Apply filters
    filtered_metrics = metrics_df[
        (metrics_df["metric_date"] >= start_date)
        & (metrics_df["metric_date"] <= end_date)
        & (metrics_df["region"].isin(selected_regions))
        & (metrics_df["entity_name"].isin(selected_entity_names))
    ].copy()

    filtered_anomalies = anomalies_df[
        (anomalies_df["metric_date"] >= start_date)
        & (anomalies_df["metric_date"] <= end_date)
        & (anomalies_df["region"].isin(selected_regions))
        & (anomalies_df["entity_name"].isin(selected_entity_names))
    ].copy()

    active_anomalies = filtered_anomalies[
        filtered_anomalies["is_anomaly"] & filtered_anomalies["severity"].isin(severity_filter)
    ].copy()

    # --- Executive KPI Cards ---
    rev_total, rev_delta = _compute_recent_delta(filtered_metrics, "gross_revenue", "sum")
    ord_total, ord_delta = _compute_recent_delta(filtered_metrics, "total_orders", "sum")
    inv_total, inv_delta = _compute_recent_delta(filtered_metrics, "net_inventory_delta", "sum")
    err_avg, err_delta = _compute_recent_delta(filtered_metrics, "error_rate_pct", "mean")
    lat_avg, lat_delta = _compute_recent_delta(filtered_metrics, "avg_latency_ms", "mean")

    col1, col2, col3, col4, col5 = st.columns(5)
    col1.metric(
        "Gross Revenue",
        f"${rev_total:,.0f}",
        f"{rev_delta:+.1f}% vs prior 7d" if rev_delta is not None else None,
    )
    col2.metric(
        "Total Orders",
        f"{int(ord_total):,}",
        f"{ord_delta:+.1f}% vs prior 7d" if ord_delta is not None else None,
    )
    col3.metric(
        "Net Inventory Delta",
        f"{inv_total:+,.0f} units",
        f"{inv_delta:+.1f}% vs prior 7d" if inv_delta is not None else None,
    )
    col4.metric(
        "Avg Error Rate",
        f"{err_avg:.2f}%",
        f"{err_delta:+.1f}% vs prior 7d" if err_delta is not None else None,
        delta_color="inverse",
    )
    col5.metric(
        "Flagged Anomalies",
        f"{len(active_anomalies)}",
        f"{int((active_anomalies['severity'] == 'critical').sum())} critical",
        delta_color="inverse",
    )

    st.divider()

    # --- Primary Charts ---
    chart_left, chart_right = st.columns(2)

    with chart_left:
        st.subheader("Daily Gross Revenue & Order Volume")
        daily_agg = (
            filtered_metrics.groupby("metric_date", as_index=False)
            .agg(gross_revenue=("gross_revenue", "sum"), total_orders=("total_orders", "sum"))
            .sort_values("metric_date")
        )
        fig_rev = go.Figure()
        fig_rev.add_trace(
            go.Scatter(
                x=daily_agg["metric_date"],
                y=daily_agg["gross_revenue"],
                mode="lines+markers",
                name="Gross Revenue ($)",
                line=dict(color="#1f77b4", width=2.5),
            )
        )
        fig_rev.add_trace(
            go.Bar(
                x=daily_agg["metric_date"],
                y=daily_agg["total_orders"],
                name="Total Orders",
                yaxis="y2",
                opacity=0.25,
                marker_color="#2ca02c",
            )
        )
        fig_rev.update_layout(
            height=380,
            margin=dict(l=10, r=10, t=20, b=10),
            yaxis=dict(title="Revenue ($)"),
            yaxis2=dict(title="Orders", overlaying="y", side="right"),
            legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
        )
        st.plotly_chart(fig_rev, use_container_width=True)

    with chart_right:
        st.subheader(f"Anomaly Deep-Dive: `{monitored_metric}` vs 7-Day Baseline")
        metric_series = filtered_anomalies[
            filtered_anomalies["metric_name"] == monitored_metric
        ].copy()
        if not metric_series.empty:
            daily_anom_agg = (
                metric_series.groupby("metric_date", as_index=False)
                .agg(
                    metric_value=("metric_value", "mean"),
                    rolling_mean_7d=("rolling_mean_7d", "mean"),
                )
                .sort_values("metric_date")
            )
            flagged_pts = metric_series[
                metric_series["is_anomaly"] & metric_series["severity"].isin(severity_filter)
            ]
            flagged_dates = (
                flagged_pts.groupby("metric_date", as_index=False)["metric_value"]
                .mean()
                .merge(
                    daily_anom_agg[["metric_date", "metric_value"]],
                    on="metric_date",
                    suffixes=("_entity", "_agg"),
                )
            )

            fig_anom = go.Figure()
            fig_anom.add_trace(
                go.Scatter(
                    x=daily_anom_agg["metric_date"],
                    y=daily_anom_agg["metric_value"],
                    mode="lines",
                    name="Actual (Entity Mean)",
                    line=dict(color="#0ea5e9", width=2.5),
                )
            )
            fig_anom.add_trace(
                go.Scatter(
                    x=daily_anom_agg["metric_date"],
                    y=daily_anom_agg["rolling_mean_7d"],
                    mode="lines",
                    name="7D Rolling Baseline",
                    line=dict(color="#94a3b8", width=2, dash="dash"),
                )
            )
            if not flagged_dates.empty:
                fig_anom.add_trace(
                    go.Scatter(
                        x=flagged_dates["metric_date"],
                        y=flagged_dates["metric_value_agg"],
                        mode="markers",
                        name="Anomaly Day",
                        marker=dict(color="#ef4444", size=11, symbol="diamond"),
                    )
                )
            fig_anom.update_layout(
                height=380,
                margin=dict(l=10, r=10, t=20, b=10),
                yaxis=dict(title=monitored_metric),
                legend=dict(orientation="h", yanchor="bottom", y=1.02, x=0),
            )
            st.plotly_chart(fig_anom, use_container_width=True)
        else:
            st.info("No anomaly series rows match the current filter.")

    # --- Entity Performance & Anomaly Table ---
    tab_anomalies, tab_entities, tab_raw = st.tabs(
        ["🚨 Anomaly Alerts", "🏢 Entity Breakdown", "📄 Daily Metrics Explorer"]
    )

    with tab_anomalies:
        st.markdown(
            "Detected operational spikes and drops "
            "(`|Z-score| >= 2.0` vs prior 7-day rolling baseline)."
        )
        display_cols = [
            "metric_date",
            "entity_id",
            "entity_name",
            "region",
            "metric_name",
            "metric_value",
            "rolling_mean_7d",
            "rolling_std_7d",
            "z_score",
            "direction",
            "severity",
        ]
        st.dataframe(active_anomalies[display_cols], use_container_width=True, hide_index=True)
        st.download_button(
            label="⬇️ Export Flagged Anomalies (CSV)",
            data=active_anomalies[display_cols].to_csv(index=False).encode("utf-8"),
            file_name="metricforge_anomalies.csv",
            mime="text/csv",
        )

    with tab_entities:
        entity_summary = (
            filtered_metrics.groupby(
                ["entity_id", "entity_name", "entity_type", "region", "segment"], as_index=False
            )
            .agg(
                gross_revenue=("gross_revenue", "sum"),
                total_orders=("total_orders", "sum"),
                completed_orders=("completed_orders", "sum"),
                net_inventory_delta=("net_inventory_delta", "sum"),
                avg_latency_ms=("avg_latency_ms", "mean"),
                error_rate_pct=("error_rate_pct", "mean"),
            )
            .sort_values("gross_revenue", ascending=False)
        )
        entity_summary["avg_latency_ms"] = entity_summary["avg_latency_ms"].round(2)
        entity_summary["error_rate_pct"] = entity_summary["error_rate_pct"].round(3)
        st.dataframe(entity_summary, use_container_width=True, hide_index=True)

    with tab_raw:
        st.dataframe(
            filtered_metrics.sort_values(["metric_date", "entity_id"], ascending=[False, True]),
            use_container_width=True,
            hide_index=True,
        )
        st.download_button(
            label="⬇️ Export Filtered Daily Metrics (CSV)",
            data=filtered_metrics.to_csv(index=False).encode("utf-8"),
            file_name="metricforge_daily_metrics.csv",
            mime="text/csv",
        )


if __name__ == "__main__":
    main()
