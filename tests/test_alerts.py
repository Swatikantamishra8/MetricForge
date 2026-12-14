"""Tests for Slack & Telegram anomaly alert dispatcher."""

from __future__ import annotations

from datetime import date, datetime, timezone

import duckdb
import pandas as pd

from analytics.alerts import dispatch_alerts
from pipeline.config import MetricForgeSettings


def _seed_anomalies_db(settings: MetricForgeSettings) -> None:
    df = pd.DataFrame(
        [
            {
                "anomaly_id": "2026-03-10_ENT-001_gross_revenue",
                "metric_date": date(2026, 3, 10),
                "entity_id": "ENT-001",
                "metric_name": "gross_revenue",
                "metric_value": 5200.0,
                "rolling_mean_7d": 1500.0,
                "rolling_std_7d": 250.0,
                "z_score": 14.8,
                "direction": "spike",
                "severity": "critical",
                "is_anomaly": True,
                "method": "zscore",
                "day_of_week_seasonal": False,
                "detected_at": datetime(2026, 3, 10, 12, 0, tzinfo=timezone.utc),
            }
        ]
    )
    with duckdb.connect(str(settings.duckdb_path)) as conn:
        conn.execute("CREATE SCHEMA IF NOT EXISTS marts;")
        conn.register("_anom", df)
        conn.execute("CREATE TABLE marts.mart_anomalies AS SELECT * FROM _anom;")
        conn.unregister("_anom")


def test_slack_and_telegram_dispatch_with_deduplication(tmp_path) -> None:
    """Verify Slack & Telegram payload structure and DuckDB alert deduplication."""
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    cfg = MetricForgeSettings(
        METRICFORGE_DATA_DIR=data_dir,
        METRICFORGE_DUCKDB_PATH=data_dir / "alerts_test.duckdb",
        SLACK_WEBHOOK_URL="https://hooks.slack.test/services/123",
        TELEGRAM_BOT_TOKEN="12345:ABC",
        TELEGRAM_CHAT_ID="-100999",
    )
    _seed_anomalies_db(cfg)

    sent_requests: list[tuple[str, dict]] = []

    class _FakeResponse:
        def raise_for_status(self) -> None:
            return None

    def _fake_post(url: str, json: dict, timeout: int = 15):
        sent_requests.append((url, json))
        return _FakeResponse()

    slack_res = dispatch_alerts("slack", settings=cfg, http_post=_fake_post)
    assert slack_res["dispatched"] == 1
    assert "blocks" in slack_res["payload"]

    # Re-run on Slack must deduplicate (0 sent)
    slack_repeat = dispatch_alerts("slack", settings=cfg, http_post=_fake_post)
    assert slack_repeat["dispatched"] == 0

    # Telegram channel tracks history independently
    tg_res = dispatch_alerts("telegram", settings=cfg, http_post=_fake_post)
    assert tg_res["dispatched"] == 1
    assert tg_res["payload"]["chat_id"] == "-100999"
    assert len(sent_requests) == 2
