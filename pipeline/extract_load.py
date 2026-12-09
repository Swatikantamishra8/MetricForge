"""Incremental ELT pipeline for extracting operational data into DuckDB.

Supports extracting from local staging files (Parquet/CSV) or PostgreSQL,
validating strict column/type contracts, and performing idempotent watermark-based
upserts into the DuckDB `raw` schema.
"""

from __future__ import annotations

import argparse
import logging
import sys
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("metricforge.elt")


class SchemaValidationError(ValueError):
    """Raised when an extracted source batch violates its schema contract."""


@dataclass(frozen=True)
class TableContract:
    """Schema and incremental loading contract for a raw operational table."""

    name: str
    primary_key: str
    watermark_col: str
    columns: dict[str, str]


@dataclass(frozen=True)
class LoadResult:
    """Summary of an incremental table load."""

    table_name: str
    rows_extracted: int
    rows_loaded: int
    previous_watermark: str | None
    new_watermark: str | None


TABLE_CONTRACTS: dict[str, TableContract] = {
    "orders": TableContract(
        name="orders",
        primary_key="order_id",
        watermark_col="updated_at",
        columns={
            "order_id": "string",
            "entity_id": "string",
            "entity_name": "string",
            "entity_type": "string",
            "region": "string",
            "segment": "string",
            "order_date": "date",
            "updated_at": "datetime",
            "status": "string",
            "category": "string",
            "quantity": "numeric",
            "unit_price": "numeric",
            "total_amount": "numeric",
        },
    ),
    "inventory_movements": TableContract(
        name="inventory_movements",
        primary_key="movement_id",
        watermark_col="updated_at",
        columns={
            "movement_id": "string",
            "entity_id": "string",
            "movement_date": "date",
            "updated_at": "datetime",
            "warehouse": "string",
            "movement_type": "string",
            "quantity_delta": "numeric",
            "unit_cost": "numeric",
        },
    ),
    "system_activity": TableContract(
        name="system_activity",
        primary_key="event_id",
        watermark_col="event_timestamp",
        columns={
            "event_id": "string",
            "entity_id": "string",
            "event_date": "date",
            "event_timestamp": "datetime",
            "service_name": "string",
            "status_code": "numeric",
            "latency_ms": "numeric",
            "request_count": "numeric",
            "error_count": "numeric",
        },
    ),
}


def validate_dataframe(contract: TableContract, df: pd.DataFrame) -> pd.DataFrame:
    """Validate required columns, data types, and primary key integrity."""
    missing = [col for col in contract.columns if col not in df.columns]
    if missing:
        raise SchemaValidationError(
            f"Table '{contract.name}' is missing required columns: {missing}"
        )

    validated = df[list(contract.columns.keys())].copy()
    if validated.empty:
        return validated

    if validated[contract.primary_key].isna().any():
        raise SchemaValidationError(
            f"Table '{contract.name}' contains NULL values in primary key '{contract.primary_key}'."
        )

    for col, logical_type in contract.columns.items():
        try:
            if logical_type == "string":
                validated[col] = validated[col].astype(str)
            elif logical_type == "numeric":
                validated[col] = pd.to_numeric(validated[col], errors="raise")
                if validated[col].isna().any():
                    raise ValueError(f"Column '{col}' contains NaN values.")
            elif logical_type == "datetime":
                validated[col] = pd.to_datetime(validated[col], utc=True, errors="raise")
            elif logical_type == "date":
                validated[col] = pd.to_datetime(validated[col], errors="raise").dt.date
        except Exception as exc:
            raise SchemaValidationError(
                f"Table '{contract.name}' failed {logical_type} validation on column '{col}': {exc}"
            ) from exc

    return validated


def _ensure_metadata_tables(conn: duckdb.DuckDBPyConnection) -> None:
    """Ensure `raw` schema and `_etl_watermarks` metadata table exist."""
    conn.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS raw._etl_watermarks (
            table_name VARCHAR PRIMARY KEY,
            last_watermark TIMESTAMP WITH TIME ZONE,
            rows_loaded BIGINT,
            updated_at TIMESTAMP WITH TIME ZONE
        );
        """
    )


def _get_last_watermark(
    conn: duckdb.DuckDBPyConnection,
    table_name: str,
) -> pd.Timestamp | None:
    """Fetch stored watermark timestamp for a table, or None if never loaded."""
    row = conn.execute(
        "SELECT last_watermark FROM raw._etl_watermarks WHERE table_name = ?;",
        [table_name],
    ).fetchone()
    if row is None or row[0] is None:
        return None
    return (
        pd.Timestamp(row[0]).tz_localize("UTC")
        if pd.Timestamp(row[0]).tzinfo is None
        else pd.Timestamp(row[0]).tz_convert("UTC")
    )


def _extract_from_local(
    contract: TableContract,
    staging_dir: Path,
    last_watermark: pd.Timestamp | None,
) -> pd.DataFrame:
    """Extract records from Parquet (preferred) or CSV in staging_dir."""
    parquet_file = staging_dir / f"{contract.name}.parquet"
    csv_file = staging_dir / f"{contract.name}.csv"

    if parquet_file.exists():
        df = pd.read_parquet(parquet_file)
    elif csv_file.exists():
        df = pd.read_csv(csv_file)
    else:
        raise FileNotFoundError(
            f"No staging file found for '{contract.name}' in {staging_dir} "
            f"(expected {parquet_file.name} or {csv_file.name})."
        )

    validated = validate_dataframe(contract, df)
    if last_watermark is not None and not validated.empty:
        validated = validated[validated[contract.watermark_col] > last_watermark].copy()
    return validated


def _extract_from_postgres(
    contract: TableContract,
    postgres_dsn: str,
    last_watermark: pd.Timestamp | None,
) -> pd.DataFrame:
    """Extract records from PostgreSQL incrementally by watermark."""
    from sqlalchemy import create_engine, text

    engine = create_engine(postgres_dsn)
    with engine.connect() as pg_conn:
        if last_watermark is not None:
            query = text(
                f"SELECT * FROM {contract.name} "
                f"WHERE {contract.watermark_col} > :last_wm "
                f"ORDER BY {contract.watermark_col} ASC"
            )
            df = pd.read_sql_query(
                query, con=pg_conn, params={"last_wm": last_watermark.to_pydatetime()}
            )
        else:
            query = text(f"SELECT * FROM {contract.name}")
            df = pd.read_sql_query(query, con=pg_conn)

    return validate_dataframe(contract, df)


def _upsert_batch(
    conn: duckdb.DuckDBPyConnection,
    contract: TableContract,
    batch_df: pd.DataFrame,
) -> int:
    """Deduplicate and upsert validated batch into `raw.<table_name>`."""
    if batch_df.empty:
        return 0

    # Keep latest record per primary key within the incoming batch
    deduped = (
        batch_df.sort_values(contract.watermark_col)
        .drop_duplicates(subset=[contract.primary_key], keep="last")
        .reset_index(drop=True)
    )

    conn.register("_incoming_batch", deduped)
    try:
        conn.execute(
            f"CREATE TABLE IF NOT EXISTS raw.{contract.name} AS "
            f"SELECT * FROM _incoming_batch WHERE 1 = 0;"
        )
        conn.execute(
            f"DELETE FROM raw.{contract.name} "
            f"WHERE {contract.primary_key} IN (SELECT {contract.primary_key} FROM _incoming_batch);"
        )
        conn.execute(f"INSERT INTO raw.{contract.name} SELECT * FROM _incoming_batch;")
    finally:
        conn.unregister("_incoming_batch")

    return len(deduped)


def run_extract_load(
    source: str | None = None,
    settings: MetricForgeSettings | None = None,
    tables: list[str] | None = None,
) -> dict[str, LoadResult]:
    """Run incremental extraction and loading for configured operational tables."""
    cfg = settings or get_settings()
    target_source = source or cfg.source_mode
    target_tables = tables or list(TABLE_CONTRACTS.keys())

    cfg.duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    results: dict[str, LoadResult] = {}

    logger.info(
        "Starting incremental ELT (source=%s, duckdb=%s)",
        target_source,
        cfg.duckdb_path,
    )

    with duckdb.connect(str(cfg.duckdb_path)) as conn:
        _ensure_metadata_tables(conn)

        for table_name in target_tables:
            if table_name not in TABLE_CONTRACTS:
                raise ValueError(f"Unknown table '{table_name}'. Valid: {list(TABLE_CONTRACTS)}")
            contract = TABLE_CONTRACTS[table_name]
            last_wm = _get_last_watermark(conn, table_name)

            if target_source == "local":
                batch_df = _extract_from_local(contract, cfg.staging_dir, last_wm)
            elif target_source == "postgres":
                batch_df = _extract_from_postgres(contract, cfg.postgres_dsn, last_wm)
            else:
                raise ValueError(f"Unsupported source mode: {target_source!r}")

            extracted_count = len(batch_df)
            if extracted_count == 0:
                logger.info(
                    "Table '%s': 0 new rows since watermark %s.",
                    table_name,
                    last_wm.isoformat() if last_wm else "None",
                )
                results[table_name] = LoadResult(
                    table_name=table_name,
                    rows_extracted=0,
                    rows_loaded=0,
                    previous_watermark=last_wm.isoformat() if last_wm else None,
                    new_watermark=last_wm.isoformat() if last_wm else None,
                )
                continue

            conn.begin()
            try:
                loaded_count = _upsert_batch(conn, contract, batch_df)
                new_wm = pd.Timestamp(batch_df[contract.watermark_col].max())
                if new_wm.tzinfo is None:
                    new_wm = new_wm.tz_localize("UTC")
                else:
                    new_wm = new_wm.tz_convert("UTC")

                conn.execute(
                    """
                    INSERT INTO raw._etl_watermarks (
                        table_name, last_watermark, rows_loaded, updated_at
                    )
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (table_name) DO UPDATE SET
                        last_watermark = EXCLUDED.last_watermark,
                        rows_loaded = raw._etl_watermarks.rows_loaded + EXCLUDED.rows_loaded,
                        updated_at = EXCLUDED.updated_at;
                    """,
                    [table_name, new_wm.to_pydatetime(), loaded_count, datetime.now(timezone.utc)],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

            logger.info(
                "Table '%s': extracted=%d, upserted=%d, new_watermark=%s",
                table_name,
                extracted_count,
                loaded_count,
                new_wm.isoformat(),
            )
            results[table_name] = LoadResult(
                table_name=table_name,
                rows_extracted=extracted_count,
                rows_loaded=loaded_count,
                previous_watermark=last_wm.isoformat() if last_wm else None,
                new_watermark=new_wm.isoformat(),
            )

    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run MetricForge incremental ELT into DuckDB.")
    parser.add_argument(
        "--source",
        choices=["local", "postgres"],
        default=None,
        help="Source system to extract from (default: METRICFORGE_SOURCE_MODE).",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of tables to extract.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    run_extract_load(source=args.source, tables=args.tables)
