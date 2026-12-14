"""Unit and integration tests for `pipeline.extract_load`."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone

import duckdb
import pandas as pd
import pytest

from pipeline.config import MetricForgeSettings
from pipeline.extract_load import (
    TABLE_CONTRACTS,
    SchemaValidationError,
    run_extract_load,
    validate_dataframe,
)
from scripts.seed_data import generate_operational_datasets, save_to_local_staging


def test_initial_and_incremental_load_idempotency(temp_settings: MetricForgeSettings) -> None:
    """Verify full initial load, zero-row no-op re-run, and incremental upsert."""
    datasets = generate_operational_datasets(days=15, random_seed=7, end_date=date(2026, 3, 15))
    save_to_local_staging(datasets, temp_settings.staging_dir)

    first_run = run_extract_load(source="local", settings=temp_settings)
    assert first_run["orders"].rows_loaded == len(datasets["orders"])
    assert first_run["inventory_movements"].rows_loaded == len(datasets["inventory_movements"])
    assert first_run["system_activity"].rows_loaded == len(datasets["system_activity"])

    # Second run without new rows must extract 0 rows
    second_run = run_extract_load(source="local", settings=temp_settings)
    assert all(res.rows_loaded == 0 for res in second_run.values())

    # Append 1 new order and update 1 existing order with a newer watermark
    orders_df = datasets["orders"].copy()
    max_ts = pd.to_datetime(orders_df["updated_at"], utc=True).max()
    new_ts = max_ts + timedelta(hours=2)

    updated_existing = orders_df.iloc[[0]].copy()
    updated_existing["total_amount"] = 9999.99
    updated_existing["updated_at"] = new_ts

    brand_new = orders_df.iloc[[0]].copy()
    brand_new["order_id"] = "ORD-9999999"
    brand_new["total_amount"] = 555.55
    brand_new["updated_at"] = new_ts + timedelta(minutes=5)

    combined = pd.concat([orders_df, updated_existing, brand_new], ignore_index=True)
    combined.to_parquet(temp_settings.staging_dir / "orders.parquet", index=False)

    third_run = run_extract_load(source="local", settings=temp_settings, tables=["orders"])
    assert third_run["orders"].rows_loaded == 2

    with duckdb.connect(str(temp_settings.duckdb_path), read_only=True) as conn:
        total_orders = conn.execute("SELECT COUNT(*) FROM raw.orders;").fetchone()[0]
        updated_amt = conn.execute(
            "SELECT total_amount FROM raw.orders WHERE order_id = ?;",
            [orders_df.iloc[0]["order_id"]],
        ).fetchone()[0]
        assert total_orders == len(orders_df) + 1
        assert updated_amt == pytest.approx(9999.99)


def test_csv_fallback_when_parquet_missing(temp_settings: MetricForgeSettings) -> None:
    """Ensure extractor falls back to CSV when Parquet file is absent."""
    datasets = generate_operational_datasets(days=5, random_seed=11, end_date=date(2026, 3, 10))
    for name, df in datasets.items():
        df.to_csv(temp_settings.staging_dir / f"{name}.csv", index=False)

    results = run_extract_load(source="local", settings=temp_settings)
    assert results["orders"].rows_loaded == len(datasets["orders"])


def test_schema_validation_rejects_missing_columns() -> None:
    """Missing required column must raise SchemaValidationError."""
    bad_df = pd.DataFrame({"order_id": ["ORD-1"], "entity_id": ["ENT-001"]})
    with pytest.raises(SchemaValidationError, match="missing required columns"):
        validate_dataframe(TABLE_CONTRACTS["orders"], bad_df)


def test_schema_validation_rejects_null_primary_key() -> None:
    """NULL primary key must raise SchemaValidationError."""
    df = pd.DataFrame(
        [
            {
                "order_id": None,
                "entity_id": "ENT-001",
                "entity_name": "North America Storefront",
                "entity_type": "ecommerce",
                "region": "NA",
                "segment": "B2C",
                "order_date": date(2026, 3, 1),
                "updated_at": datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc),
                "status": "completed",
                "category": "Electronics",
                "quantity": 1,
                "unit_price": 50.0,
                "total_amount": 50.0,
            }
        ]
    )
    with pytest.raises(SchemaValidationError, match="NULL values in primary key"):
        validate_dataframe(TABLE_CONTRACTS["orders"], df)


def test_schema_validation_rejects_invalid_numeric_value() -> None:
    """Non-numeric value in numeric column must raise SchemaValidationError."""
    df = pd.DataFrame(
        [
            {
                "order_id": "ORD-1",
                "entity_id": "ENT-001",
                "entity_name": "North America Storefront",
                "entity_type": "ecommerce",
                "region": "NA",
                "segment": "B2C",
                "order_date": date(2026, 3, 1),
                "updated_at": datetime(2026, 3, 1, 12, 0, tzinfo=timezone.utc),
                "status": "completed",
                "category": "Electronics",
                "quantity": 1,
                "unit_price": 50.0,
                "total_amount": "not-a-number",
            }
        ]
    )
    with pytest.raises(SchemaValidationError, match="failed numeric validation"):
        validate_dataframe(TABLE_CONTRACTS["orders"], df)


def test_dry_run_performs_zero_duckdb_writes(temp_settings: MetricForgeSettings) -> None:
    """Verify `--dry-run` validates source data without creating or modifying DuckDB."""
    datasets = generate_operational_datasets(days=5, random_seed=19, end_date=date(2026, 3, 12))
    save_to_local_staging(datasets, temp_settings.staging_dir)

    assert not temp_settings.duckdb_path.exists()
    dry_results = run_extract_load(source="local", settings=temp_settings, dry_run=True)

    assert not temp_settings.duckdb_path.exists()
    assert dry_results["orders"].dry_run is True
    assert dry_results["orders"].rows_extracted == len(datasets["orders"])
    assert dry_results["orders"].rows_loaded == 0
