"""Shared pytest fixtures for MetricForge."""

from __future__ import annotations

from pathlib import Path

import pytest

from pipeline.config import MetricForgeSettings


@pytest.fixture()
def temp_settings(tmp_path: Path) -> MetricForgeSettings:
    """Create isolated MetricForgeSettings backed by pytest tmp_path."""
    data_dir = tmp_path / "data"
    staging_dir = data_dir / "staging"
    staging_dir.mkdir(parents=True, exist_ok=True)
    return MetricForgeSettings(
        METRICFORGE_SOURCE_MODE="local",
        METRICFORGE_DATA_DIR=data_dir,
        METRICFORGE_STAGING_DIR=staging_dir,
        METRICFORGE_DUCKDB_PATH=data_dir / "test_metricforge.duckdb",
        METRICFORGE_SEED_DAYS=20,
        METRICFORGE_RANDOM_SEED=42,
    )
