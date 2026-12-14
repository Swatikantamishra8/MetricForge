"""Slack & Telegram anomaly alert dispatcher with DuckDB deduplication."""

from __future__ import annotations

import argparse
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Literal

import duckdb
import pandas as pd
import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logger = logging.getLogger("metricforge.alerts")

AlertChannel = Literal["slack", "telegram"]


def _ensure_alert_history(conn: duckdb.DuckDBPyConnection) -> None:
    """Create `marts._alert_history` table for alert deduplication."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS marts;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS marts._alert_history (
            anomaly_id VARCHAR,
            channel VARCHAR,
            sent_at TIMESTAMP WITH TIME ZONE,
            PRIMARY KEY (anomaly_id, channel)
        );
        """
    )


def format_slack_payload(anomalies_df: pd.DataFrame) -> dict[str, Any]:
    """Format flagged anomalies as a Slack Block Kit message payload."""
    blocks: list[dict[str, Any]] = [
        {
            "type": "header",
            "text": {
                "type": "plain_text",
                "text": f"MetricForge Alert: {len(anomalies_df)} Operational Anomalies Detected",
            },
        }
    ]
    for _, row in anomalies_df.head(15).iterrows():
        icon = "🔴" if row["severity"] == "critical" else "🟠"
        blocks.append(
            {
                "type": "section",
                "text": {
                    "type": "mrkdwn",
                    "text": (
                        f"{icon} *[{str(row['severity']).upper()}]* `{row['metric_name']}` "
                        f"on *{row['entity_id']}* ({row['metric_date']})\n"
                        f"Value: `{row['metric_value']:.2f}` | "
                        f"Baseline: `{row['rolling_mean_7d']:.2f}` "
                        f"| Z-score: `{row['z_score']:+.2f}` ({row['direction']})"
                    ),
                },
            }
        )
    return {"blocks": blocks}


def format_telegram_payload(anomalies_df: pd.DataFrame, chat_id: str) -> dict[str, Any]:
    """Format flagged anomalies as a Telegram Bot API `sendMessage` payload."""
    lines = [f"*MetricForge Alert: {len(anomalies_df)} Anomalies Detected*"]
    for _, row in anomalies_df.head(15).iterrows():
        icon = "🔴" if row["severity"] == "critical" else "🟠"
        lines.append(
            f"{icon} [{str(row['severity']).upper()}] `{row['metric_name']}` "
            f"({row['entity_id']} on {row['metric_date']}): "
            f"{row['metric_value']:.2f} vs {row['rolling_mean_7d']:.2f} "
            f"(z={row['z_score']:+.2f}, {row['direction']})"
        )
    return {
        "chat_id": chat_id,
        "text": "\n".join(lines),
        "parse_mode": "Markdown",
    }


def _fetch_pending_anomalies(
    conn: duckdb.DuckDBPyConnection,
    channel: AlertChannel,
    severity_filter: str = "all",
) -> pd.DataFrame:
    """Return flagged anomalies not yet dispatched to `channel`."""
    severity_clause = (
        "AND a.severity = 'critical'"
        if severity_filter == "critical"
        else "AND a.severity IN ('critical', 'warning')"
    )
    query = f"""
        SELECT a.*
        FROM marts.mart_anomalies a
        LEFT JOIN marts._alert_history h
            ON a.anomaly_id = h.anomaly_id AND h.channel = ?
        WHERE a.is_anomaly = TRUE
          AND h.anomaly_id IS NULL
          {severity_clause}
        ORDER BY a.metric_date DESC, ABS(a.z_score) DESC;
    """
    return conn.execute(query, [channel]).fetchdf()


def dispatch_alerts(
    channel: AlertChannel,
    settings: MetricForgeSettings | None = None,
    severity: str = "all",
    dry_run: bool = False,
    tenant: str | None = None,
    http_post: Any = None,
) -> dict[str, Any]:
    """Dispatch pending anomaly alerts to Slack or Telegram with deduplication."""
    cfg = settings or get_settings()
    duckdb_path = cfg.resolve_duckdb_path(tenant)
    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB database not found at {duckdb_path}")

    post_fn = http_post or requests.post

    with duckdb.connect(str(duckdb_path)) as conn:
        _ensure_alert_history(conn)
        pending = _fetch_pending_anomalies(conn, channel=channel, severity_filter=severity)

        if pending.empty:
            logger.info("No new '%s' anomalies to alert on channel '%s'.", severity, channel)
            return {"channel": channel, "dispatched": 0, "dry_run": dry_run, "payload": None}

        if channel == "slack":
            if not dry_run and not cfg.slack_webhook_url:
                raise ValueError("SLACK_WEBHOOK_URL is required unless --dry-run is set.")
            payload = format_slack_payload(pending)
            target_url = cfg.slack_webhook_url or ""
        elif channel == "telegram":
            if not dry_run and (not cfg.telegram_bot_token or not cfg.telegram_chat_id):
                raise ValueError(
                    "TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID are required unless --dry-run is set."
                )
            payload = format_telegram_payload(pending, chat_id=cfg.telegram_chat_id or "dry-run")
            target_url = f"https://api.telegram.org/bot{cfg.telegram_bot_token}/sendMessage"
        else:
            raise ValueError(f"Unsupported alert channel: {channel!r}")

        if not dry_run:
            resp = post_fn(target_url, json=payload, timeout=15)
            resp.raise_for_status()

            now_ts = datetime.now(timezone.utc)
            conn.begin()
            try:
                for anomaly_id in pending["anomaly_id"].tolist():
                    conn.execute(
                        """
                        INSERT INTO marts._alert_history (anomaly_id, channel, sent_at)
                        VALUES (?, ?, ?)
                        ON CONFLICT (anomaly_id, channel) DO NOTHING;
                        """,
                        [anomaly_id, channel, now_ts],
                    )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

        logger.info(
            "Alert dispatch complete (channel=%s, count=%d, dry_run=%s).",
            channel,
            len(pending),
            dry_run,
        )
        return {
            "channel": channel,
            "dispatched": len(pending),
            "dry_run": dry_run,
            "payload": payload,
        }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Dispatch MetricForge anomaly alerts.")
    parser.add_argument("--channel", choices=["slack", "telegram"], required=True)
    parser.add_argument("--severity", choices=["all", "critical"], default="all")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--tenant", default=None)
    return parser.parse_args(argv)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    args = parse_args()
    dispatch_alerts(
        channel=args.channel,
        severity=args.severity,
        dry_run=args.dry_run,
        tenant=args.tenant,
    )
