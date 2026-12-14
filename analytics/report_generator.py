"""Executive PDF report generator for MetricForge."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd
from fpdf import FPDF

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logger = logging.getLogger("metricforge.report")


def build_executive_pdf_bytes(
    metrics_df: pd.DataFrame,
    anomalies_df: pd.DataFrame,
    title: str = "MetricForge Executive Analytics Report",
) -> bytes:
    """Render a multi-section executive PDF summary and return raw PDF bytes."""
    pdf = FPDF()
    pdf.set_auto_page_break(auto=True, margin=15)
    pdf.add_page()

    # Header
    pdf.set_font("Helvetica", "B", 18)
    pdf.cell(0, 10, title, new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 10)
    generated_str = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC")
    pdf.cell(0, 6, f"Generated: {generated_str}", new_x="LMARGIN", new_y="NEXT")
    pdf.ln(4)

    # Section 1: Executive KPIs
    pdf.set_font("Helvetica", "B", 13)
    pdf.cell(0, 8, "1. Executive KPI Summary", new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "", 10)

    total_rev = float(metrics_df["gross_revenue"].sum()) if not metrics_df.empty else 0.0
    total_orders = int(metrics_df["total_orders"].sum()) if not metrics_df.empty else 0
    net_inv = float(metrics_df["net_inventory_delta"].sum()) if not metrics_df.empty else 0.0
    avg_err = float(metrics_df["error_rate_pct"].mean()) if not metrics_df.empty else 0.0
    avg_lat = float(metrics_df["avg_latency_ms"].mean()) if not metrics_df.empty else 0.0

    flagged = (
        anomalies_df[anomalies_df["is_anomaly"]]
        if not anomalies_df.empty
        else pd.DataFrame(columns=["severity"])
    )
    crit_count = int((flagged["severity"] == "critical").sum()) if not flagged.empty else 0
    warn_count = int((flagged["severity"] == "warning").sum()) if not flagged.empty else 0

    kpis = [
        ("Gross Revenue", f"${total_rev:,.2f}"),
        ("Total Orders", f"{total_orders:,}"),
        ("Net Inventory Delta", f"{net_inv:+,.0f} units"),
        ("Mean Error Rate / Latency", f"{avg_err:.2f}% / {avg_lat:.1f} ms"),
        ("Flagged Anomalies", f"{len(flagged)} ({crit_count} critical, {warn_count} warning)"),
    ]
    for label, value in kpis:
        pdf.cell(65, 7, f"{label}:", border=0)
        pdf.cell(0, 7, value, new_x="LMARGIN", new_y="NEXT")
    pdf.ln(4)

    # Section 2: Entity Performance Breakdown
    pdf.set_font("Helvetica", "B", 13)
    pdf.cell(0, 8, "2. Entity Performance Breakdown", new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "B", 9)
    headers = ["Entity ID", "Region", "Revenue ($)", "Orders", "Err (%)"]
    widths = [35, 25, 45, 35, 30]
    for h, w in zip(headers, widths):
        pdf.cell(w, 7, h, border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 9)
    if not metrics_df.empty:
        region_col = "region" if "region" in metrics_df.columns else None
        group_cols = ["entity_id", "region"] if region_col else ["entity_id"]
        entity_agg = (
            metrics_df.groupby(group_cols, as_index=False)
            .agg(
                gross_revenue=("gross_revenue", "sum"),
                total_orders=("total_orders", "sum"),
                error_rate_pct=("error_rate_pct", "mean"),
            )
            .sort_values("gross_revenue", ascending=False)
        )
        for _, row in entity_agg.head(12).iterrows():
            reg = str(row["region"]) if region_col else "-"
            vals = [
                str(row["entity_id"]),
                reg,
                f"${row['gross_revenue']:,.0f}",
                f"{int(row['total_orders']):,}",
                f"{row['error_rate_pct']:.2f}%",
            ]
            for v, w in zip(vals, widths):
                pdf.cell(w, 6, v, border=1)
            pdf.ln()
    pdf.ln(4)

    # Section 3: Top Flagged Anomalies
    pdf.set_font("Helvetica", "B", 13)
    pdf.cell(0, 8, "3. Top Flagged Anomalies", new_x="LMARGIN", new_y="NEXT")
    pdf.set_font("Helvetica", "B", 9)
    a_headers = ["Date", "Entity", "Metric", "Value", "Z-Score", "Severity"]
    a_widths = [26, 24, 44, 30, 22, 24]
    for h, w in zip(a_headers, a_widths):
        pdf.cell(w, 7, h, border=1)
    pdf.ln()

    pdf.set_font("Helvetica", "", 9)
    if not flagged.empty:
        top_anom = flagged.sort_values(["metric_date", "z_score"], ascending=[False, False]).head(
            15
        )
        for _, row in top_anom.iterrows():
            vals = [
                str(row["metric_date"]),
                str(row["entity_id"]),
                str(row["metric_name"])[:22],
                f"{float(row['metric_value']):,.2f}",
                f"{float(row['z_score']):+.2f}",
                str(row["severity"]),
            ]
            for v, w in zip(vals, a_widths):
                pdf.cell(w, 6, v, border=1)
            pdf.ln()
    else:
        pdf.cell(
            0, 7, "No anomalies flagged in the selected dataset.", new_x="LMARGIN", new_y="NEXT"
        )

    return bytes(pdf.output())


def generate_executive_pdf(
    output_path: Path,
    settings: MetricForgeSettings | None = None,
    tenant: str | None = None,
) -> Path:
    """Query DuckDB marts and write the executive summary PDF to `output_path`."""
    cfg = settings or get_settings()
    duckdb_path = cfg.resolve_duckdb_path(tenant)
    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB database not found at {duckdb_path}")

    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        metrics_df = conn.execute(
            """
            SELECT f.*, e.region
            FROM marts.fct_daily_metrics f
            LEFT JOIN marts.dim_entities e ON f.entity_id = e.entity_id
            ORDER BY f.metric_date ASC;
            """
        ).fetchdf()
        anomalies_df = conn.execute("SELECT * FROM marts.mart_anomalies;").fetchdf()

    pdf_bytes = build_executive_pdf_bytes(metrics_df, anomalies_df)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_bytes(pdf_bytes)
    logger.info("Wrote executive PDF report (%d bytes) to %s", len(pdf_bytes), output_path)
    return output_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate MetricForge executive PDF report.")
    parser.add_argument("--output", type=Path, default=Path("report.pdf"))
    parser.add_argument("--tenant", default=None)
    return parser.parse_args(argv)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    args = parse_args()
    generate_executive_pdf(output_path=args.output, tenant=args.tenant)
