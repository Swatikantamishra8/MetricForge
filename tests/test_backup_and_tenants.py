"""Tests for multi-tenant DuckDB isolation and snapshot backup/restore."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from pipeline.backup import backup_snapshot, restore_snapshot
from pipeline.config import MetricForgeSettings


def test_tenant_workspace_path_resolution_and_validation(tmp_path: Path) -> None:
    cfg = MetricForgeSettings(
        METRICFORGE_DATA_DIR=tmp_path / "data",
        METRICFORGE_DUCKDB_PATH=tmp_path / "data" / "metricforge.duckdb",
    )
    assert cfg.resolve_duckdb_path() == tmp_path / "data" / "metricforge.duckdb"
    assert cfg.resolve_duckdb_path("acme_corp") == (
        tmp_path / "data" / "tenants" / "acme_corp" / "metricforge.duckdb"
    )
    with pytest.raises(ValueError, match="Invalid tenant identifier"):
        cfg.resolve_duckdb_path("../escape")


def test_backup_and_restore_snapshot_with_mock_s3(tmp_path: Path) -> None:
    data_dir = tmp_path / "data"
    cfg = MetricForgeSettings(
        METRICFORGE_DATA_DIR=data_dir,
        METRICFORGE_BACKUP_DIR=tmp_path / "backups",
    )
    tenant_db = cfg.resolve_duckdb_path("tenant_alpha")
    tenant_db.parent.mkdir(parents=True, exist_ok=True)

    with duckdb.connect(str(tenant_db)) as conn:
        conn.execute("CREATE SCHEMA raw;")
        conn.execute("CREATE TABLE raw.orders AS SELECT 'ORD-1' AS order_id, 42.0 AS total_amount;")

    uploaded: list[tuple[str, str, str]] = []

    class _FakeS3Client:
        def upload_file(self, filename: str, bucket: str, key: str) -> None:
            uploaded.append((filename, bucket, key))

    summary = backup_snapshot(
        settings=cfg,
        tenant="tenant_alpha",
        s3_bucket="test-bucket",
        s3_prefix="snapshots/alpha",
        s3_client=_FakeS3Client(),
    )
    snapshot_file = Path(summary["snapshot_path"])
    assert snapshot_file.exists()
    assert summary["parquet_count"] == 1
    assert len(summary["s3_uploaded_keys"]) == 2
    assert len(uploaded) == 2

    # Delete original DB and restore from snapshot
    tenant_db.unlink()
    assert not tenant_db.exists()

    restored_path = restore_snapshot(snapshot_file, settings=cfg, tenant="tenant_alpha")
    assert restored_path.exists()
    with duckdb.connect(str(restored_path), read_only=True) as conn:
        amt = conn.execute(
            "SELECT total_amount FROM raw.orders WHERE order_id = 'ORD-1';"
        ).fetchone()[0]
        assert amt == 42.0
