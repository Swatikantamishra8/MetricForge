"""Incremental ELT pipeline for extracting operational data into DuckDB.

Supports extracting from local staging files (Parquet/CSV), PostgreSQL, MySQL,
or paginated REST APIs via pluggable connectors, with strict schema validation,
idempotent watermark-based upserts, `--dry-run`, `--json-summary`, and `--tenant`.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402
from pipeline.connectors import (  # noqa: E402
    SchemaValidationError,
    TableContract,
    get_connector,
    validate_dataframe,
)

__all__ = [
    "LoadResult",
    "SchemaValidationError",
    "TABLE_CONTRACTS",
    "TableContract",
    "run_extract_load",
    "validate_dataframe",
]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("metricforge.elt")


@dataclass(frozen=True)
class LoadResult:
    """Summary of an incremental table load."""

    table_name: str
    rows_extracted: int
    rows_loaded: int
    previous_watermark: str | None
    new_watermark: str | None
    dry_run: bool = False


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
    conn: duckdb.DuckDBPyConnection | None,
    table_name: str,
) -> pd.Timestamp | None:
    """Fetch stored watermark timestamp for a table, or None if never loaded."""
    if conn is None:
        return None
    exists = conn.execute(
        """
        SELECT COUNT(*) FROM information_schema.tables
        WHERE table_schema = 'raw' AND table_name = '_etl_watermarks';
        """
    ).fetchone()[0]
    if not exists:
        return None
    row = conn.execute(
        "SELECT last_watermark FROM raw._etl_watermarks WHERE table_name = ?;",
        [table_name],
    ).fetchone()
    if row is None or row[0] is None:
        return None
    ts = pd.Timestamp(row[0])
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


def _upsert_batch(
    conn: duckdb.DuckDBPyConnection,
    contract: TableContract,
    batch_df: pd.DataFrame,
) -> int:
    """Deduplicate and upsert validated batch into `raw.<table_name>`."""
    if batch_df.empty:
        return 0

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


def _compute_new_watermark(batch_df: pd.DataFrame, watermark_col: str) -> pd.Timestamp:
    new_wm = pd.Timestamp(batch_df[watermark_col].max())
    return new_wm.tz_localize("UTC") if new_wm.tzinfo is None else new_wm.tz_convert("UTC")


def run_extract_load(
    source: str | None = None,
    settings: MetricForgeSettings | None = None,
    tables: list[str] | None = None,
    dry_run: bool = False,
    tenant: str | None = None,
) -> dict[str, LoadResult]:
    """Run incremental extraction and loading for configured operational tables."""
    cfg = settings or get_settings()
    target_source = source or cfg.source_mode
    target_tables = tables or list(TABLE_CONTRACTS.keys())
    duckdb_path = cfg.resolve_duckdb_path(tenant)
    connector = get_connector(target_source, cfg)
    results: dict[str, LoadResult] = {}

    logger.info(
        "Starting incremental ELT (source=%s, duckdb=%s, dry_run=%s)",
        target_source,
        duckdb_path,
        dry_run,
    )

    if dry_run:
        conn = duckdb.connect(str(duckdb_path), read_only=True) if duckdb_path.exists() else None
    else:
        duckdb_path.parent.mkdir(parents=True, exist_ok=True)
        conn = duckdb.connect(str(duckdb_path))

    try:
        if not dry_run and conn is not None:
            _ensure_metadata_tables(conn)

        for table_name in target_tables:
            if table_name not in TABLE_CONTRACTS:
                raise ValueError(f"Unknown table '{table_name}'. Valid: {list(TABLE_CONTRACTS)}")
            contract = TABLE_CONTRACTS[table_name]
            last_wm = _get_last_watermark(conn, table_name)
            batch_df = connector.extract(contract, last_watermark=last_wm)
            extracted_count = len(batch_df)

            if extracted_count == 0:
                prev_iso = last_wm.isoformat() if last_wm else None
                logger.info(
                    "Table '%s': 0 new rows since watermark %s.",
                    table_name,
                    prev_iso or "None",
                )
                results[table_name] = LoadResult(
                    table_name=table_name,
                    rows_extracted=0,
                    rows_loaded=0,
                    previous_watermark=prev_iso,
                    new_watermark=prev_iso,
                    dry_run=dry_run,
                )
                continue

            new_wm = _compute_new_watermark(batch_df, contract.watermark_col)

            if dry_run:
                logger.info(
                    "[DRY-RUN] Table '%s': validated=%d pending rows (candidate_watermark=%s)",
                    table_name,
                    extracted_count,
                    new_wm.isoformat(),
                )
                results[table_name] = LoadResult(
                    table_name=table_name,
                    rows_extracted=extracted_count,
                    rows_loaded=0,
                    previous_watermark=last_wm.isoformat() if last_wm else None,
                    new_watermark=new_wm.isoformat(),
                    dry_run=True,
                )
                continue

            assert conn is not None
            conn.begin()
            try:
                loaded_count = _upsert_batch(conn, contract, batch_df)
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
                    [
                        table_name,
                        new_wm.to_pydatetime(),
                        loaded_count,
                        datetime.now(timezone.utc),
                    ],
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
                dry_run=False,
            )
    finally:
        if conn is not None:
            conn.close()

    return results


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run MetricForge incremental ELT into DuckDB.")
    parser.add_argument(
        "--source",
        choices=["local", "postgres", "mysql", "rest_api"],
        default=None,
        help="Source system to extract from (default: METRICFORGE_SOURCE_MODE).",
    )
    parser.add_argument(
        "--tables",
        nargs="+",
        default=None,
        help="Optional subset of tables to extract.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate schemas and compute pending rows without writing to DuckDB.",
    )
    parser.add_argument(
        "--json-summary",
        action="store_true",
        help="Print a structured JSON summary of load results to stdout.",
    )
    parser.add_argument(
        "--tenant",
        default=None,
        help="Optional tenant identifier for isolated workspace DuckDB storage.",
    )
    return parser.parse_args(argv)


if __name__ == "__main__":
    args = parse_args()
    summary = run_extract_load(
        source=args.source,
        tables=args.tables,
        dry_run=args.dry_run,
        tenant=args.tenant,
    )
    if args.json_summary:
        print(json.dumps({k: asdict(v) for k, v in summary.items()}, indent=2))
