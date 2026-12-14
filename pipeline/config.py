"""Centralized configuration for MetricForge using environment variables."""

from __future__ import annotations

import re
from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict

_TENANT_PATTERN = re.compile(r"^[a-zA-Z0-9_-]{1,48}$")


class MetricForgeSettings(BaseSettings):
    """Application settings loaded from environment variables or `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    source_mode: Literal["local", "postgres", "mysql", "rest_api"] = Field(
        default="local",
        alias="METRICFORGE_SOURCE_MODE",
    )
    tenant_id: str | None = Field(default=None, alias="METRICFORGE_TENANT_ID")

    data_dir: Path = Field(default=Path("data"), alias="METRICFORGE_DATA_DIR")
    staging_dir: Path = Field(default=Path("data/staging"), alias="METRICFORGE_STAGING_DIR")
    duckdb_path: Path = Field(
        default=Path("data/metricforge.duckdb"),
        alias="METRICFORGE_DUCKDB_PATH",
    )
    backup_dir: Path = Field(default=Path("data/backups"), alias="METRICFORGE_BACKUP_DIR")

    # PostgreSQL Source
    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="metricforge_src", alias="POSTGRES_DB")
    postgres_user: str = Field(default="metricforge", alias="POSTGRES_USER")
    postgres_password: str = Field(default="metricforge_dev", alias="POSTGRES_PASSWORD")

    # MySQL Source
    mysql_host: str = Field(default="localhost", alias="MYSQL_HOST")
    mysql_port: int = Field(default=3306, alias="MYSQL_PORT")
    mysql_db: str = Field(default="metricforge_src", alias="MYSQL_DB")
    mysql_user: str = Field(default="metricforge", alias="MYSQL_USER")
    mysql_password: str = Field(default="metricforge_dev", alias="MYSQL_PASSWORD")

    # REST API Source
    rest_api_base_url: str = Field(
        default="http://localhost:8000",
        alias="METRICFORGE_REST_API_URL",
    )
    rest_api_token: str | None = Field(default=None, alias="METRICFORGE_REST_API_TOKEN")
    rest_api_pagination_mode: Literal["cursor", "offset"] = Field(
        default="cursor",
        alias="METRICFORGE_REST_PAGINATION_MODE",
    )
    rest_api_page_size: int = Field(default=200, alias="METRICFORGE_REST_PAGE_SIZE")

    # Anomaly Detection
    anomaly_window_days: int = Field(default=7, alias="METRICFORGE_ANOMALY_WINDOW_DAYS")
    anomaly_z_threshold: float = Field(default=2.0, alias="METRICFORGE_ANOMALY_Z_THRESHOLD")
    anomaly_method: Literal["zscore", "mad", "ewma"] = Field(
        default="zscore",
        alias="METRICFORGE_ANOMALY_METHOD",
    )

    # Alerting
    slack_webhook_url: str | None = Field(default=None, alias="SLACK_WEBHOOK_URL")
    telegram_bot_token: str | None = Field(default=None, alias="TELEGRAM_BOT_TOKEN")
    telegram_chat_id: str | None = Field(default=None, alias="TELEGRAM_CHAT_ID")

    # Cloud Backup (Optional S3 / MinIO)
    s3_backup_bucket: str | None = Field(default=None, alias="METRICFORGE_S3_BUCKET")
    s3_endpoint_url: str | None = Field(default=None, alias="METRICFORGE_S3_ENDPOINT_URL")

    # Data Generator Defaults
    seed_days: int = Field(default=90, alias="METRICFORGE_SEED_DAYS")
    random_seed: int = Field(default=42, alias="METRICFORGE_RANDOM_SEED")

    @property
    def postgres_dsn(self) -> str:
        """Return SQLAlchemy-compatible PostgreSQL connection URI."""
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    @property
    def mysql_dsn(self) -> str:
        """Return SQLAlchemy-compatible MySQL connection URI."""
        return (
            f"mysql+pymysql://{self.mysql_user}:{self.mysql_password}"
            f"@{self.mysql_host}:{self.mysql_port}/{self.mysql_db}"
        )

    def resolve_duckdb_path(self, tenant: str | None = None) -> Path:
        """Return tenant-isolated DuckDB path when tenant is specified."""
        active_tenant = tenant if tenant is not None else self.tenant_id
        if not active_tenant:
            return self.duckdb_path
        if not _TENANT_PATTERN.match(active_tenant):
            raise ValueError(
                f"Invalid tenant identifier {active_tenant!r}. "
                "Use 1-48 alphanumeric, dash, or underscore characters."
            )
        return self.data_dir / "tenants" / active_tenant / "metricforge.duckdb"


def get_settings() -> MetricForgeSettings:
    """Instantiate and return settings."""
    return MetricForgeSettings()
