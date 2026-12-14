"""Tests for Streamlit dashboard helper functions (date presets, filters, deltas)."""

from __future__ import annotations

from datetime import date

import pandas as pd

from dashboard.app import compute_recent_delta, filter_dashboard_frames, resolve_date_preset


def test_resolve_date_preset_bounds() -> None:
    min_d = date(2026, 1, 1)
    max_d = date(2026, 3, 31)

    assert resolve_date_preset(min_d, max_d, "Last 7D") == (date(2026, 3, 25), max_d)
    assert resolve_date_preset(min_d, max_d, "Last 30D") == (date(2026, 3, 2), max_d)
    assert resolve_date_preset(min_d, max_d, "Last 90D") == (date(2026, 1, 1), max_d)
    assert resolve_date_preset(min_d, max_d, "All Time") == (min_d, max_d)


def test_filter_dashboard_frames_handles_empty_dataframes() -> None:
    empty_metrics = pd.DataFrame(columns=["metric_date", "region", "entity_name", "gross_revenue"])
    empty_anomalies = pd.DataFrame(
        columns=["metric_date", "region", "entity_name", "is_anomaly", "severity"]
    )

    fm, fa, aa = filter_dashboard_frames(
        empty_metrics,
        empty_anomalies,
        start_date=date(2026, 1, 1),
        end_date=date(2026, 3, 1),
        regions=["NA"],
        entity_names=["North America Storefront"],
        severities=["critical"],
    )
    assert fm.empty
    assert fa.empty
    assert aa.empty

    val, delta = compute_recent_delta(empty_metrics, "gross_revenue")
    assert val == 0.0
    assert delta is None
