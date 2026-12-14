"""DuckDB snapshot and Parquet archive backup/restore utility (local & S3/MinIO)."""

from __future__ import annotations

import argparse
import logging
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import duckdb

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pipeline.config import MetricForgeSettings, get_settings  # noqa: E402

logger = logging.getLogger("metricforge.backup")


def _export_parquet_tables(duckdb_path: Path, export_dir: Path) -> list[Path]:
    """Export all raw and marts tables from DuckDB to Parquet files."""
    export_dir.mkdir(parents=True, exist_ok=True)
    exported: list[Path] = []
    with duckdb.connect(str(duckdb_path), read_only=True) as conn:
        rows = conn.execute(
            """
            SELECT table_schema, table_name
            FROM information_schema.tables
            WHERE table_schema IN ('raw', 'marts')
              AND table_type = 'BASE TABLE'
            ORDER BY table_schema, table_name;
            """
        ).fetchall()
        for schema, table in rows:
            out_file = export_dir / f"{schema}__{table}.parquet"
            conn.execute(f"COPY {schema}.{table} TO '{out_file.as_posix()}' (FORMAT PARQUET);")
            exported.append(out_file)
    return exported


def _upload_directory_to_s3(
    local_dir: Path,
    bucket: str,
    prefix: str,
    endpoint_url: str | None = None,
    s3_client: Any = None,
) -> list[str]:
    """Upload all files inside `local_dir` to an S3/MinIO bucket."""
    if s3_client is None:
        import boto3

        s3_client = boto3.client("s3", endpoint_url=endpoint_url)

    uploaded_keys: list[str] = []
    clean_prefix = prefix.strip("/")
    for file_path in sorted(local_dir.rglob("*")):
        if file_path.is_file():
            rel = file_path.relative_to(local_dir).as_posix()
            key = f"{clean_prefix}/{rel}" if clean_prefix else rel
            s3_client.upload_file(str(file_path), bucket, key)
            uploaded_keys.append(key)
    return uploaded_keys


def backup_snapshot(
    settings: MetricForgeSettings | None = None,
    tenant: str | None = None,
    destination: Path | None = None,
    s3_bucket: str | None = None,
    s3_prefix: str | None = None,
    s3_client: Any = None,
) -> dict[str, Any]:
    """Create a timestamped DuckDB snapshot + Parquet archive locally and optionally in S3."""
    cfg = settings or get_settings()
    duckdb_path = cfg.resolve_duckdb_path(tenant)
    if not duckdb_path.exists():
        raise FileNotFoundError(f"DuckDB database not found at {duckdb_path}")

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    tenant_label = tenant or cfg.tenant_id or "default"
    base_dir = destination or (cfg.backup_dir / tenant_label / timestamp)
    base_dir.mkdir(parents=True, exist_ok=True)

    snapshot_file = base_dir / duckdb_path.name
    shutil.copy2(duckdb_path, snapshot_file)
    parquet_files = _export_parquet_tables(duckdb_path, base_dir / "parquet")

    target_bucket = s3_bucket or cfg.s3_backup_bucket
    uploaded_keys: list[str] = []
    if target_bucket:
        prefix = s3_prefix or f"metricforge/{tenant_label}/{timestamp}"
        uploaded_keys = _upload_directory_to_s3(
            base_dir,
            bucket=target_bucket,
            prefix=prefix,
            endpoint_url=cfg.s3_endpoint_url,
            s3_client=s3_client,
        )

    logger.info(
        "Created snapshot at %s (%d parquet exports, %d S3 uploads)",
        snapshot_file,
        len(parquet_files),
        len(uploaded_keys),
    )
    return {
        "snapshot_path": str(snapshot_file),
        "parquet_count": len(parquet_files),
        "s3_uploaded_keys": uploaded_keys,
    }


def restore_snapshot(
    snapshot_file: Path,
    settings: MetricForgeSettings | None = None,
    tenant: str | None = None,
) -> Path:
    """Restore a DuckDB snapshot file to the target workspace path."""
    if not snapshot_file.exists():
        raise FileNotFoundError(f"Snapshot file not found: {snapshot_file}")

    cfg = settings or get_settings()
    target_path = cfg.resolve_duckdb_path(tenant)
    target_path.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(snapshot_file, target_path)
    logger.info("Restored snapshot %s -> %s", snapshot_file, target_path)
    return target_path


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backup or restore MetricForge DuckDB snapshots.")
    subparsers = parser.add_subparsers(dest="command", required=True)

    b_parser = subparsers.add_parser("backup", help="Create a DuckDB + Parquet snapshot.")
    b_parser.add_argument("--tenant", default=None, help="Optional tenant workspace ID.")
    b_parser.add_argument("--dest", type=Path, default=None, help="Local backup directory.")
    b_parser.add_argument("--s3-bucket", default=None, help="Optional S3/MinIO bucket name.")

    r_parser = subparsers.add_parser("restore", help="Restore a DuckDB snapshot file.")
    r_parser.add_argument("snapshot", type=Path, help="Path to `.duckdb` snapshot file.")
    r_parser.add_argument("--tenant", default=None, help="Optional tenant workspace ID.")

    return parser.parse_args(argv)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    args = parse_args()
    if args.command == "backup":
        backup_snapshot(tenant=args.tenant, destination=args.dest, s3_bucket=args.s3_bucket)
    elif args.command == "restore":
        restore_snapshot(args.snapshot, tenant=args.tenant)
