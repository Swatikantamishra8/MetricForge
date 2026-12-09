"""Centralized configuration for MetricForge using environment variables."""

from __future__ import annotations

from pathlib import Path
from typing import Literal

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class MetricForgeSettings(BaseSettings):
    """Application settings loaded from environment variables or `.env`."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    source_mode: Literal["local", "postgres"] = Field(
        default="local",
        alias="METRICFORGE_SOURCE_MODE",
    )
    data_dir: Path = Field(default=Path("data"), alias="METRICFORGE_DATA_DIR")
    staging_dir: Path = Field(default=Path("data/staging"), alias="METRICFORGE_STAGING_DIR")
    duckdb_path: Path = Field(
        default=Path("data/metricforge.duckdb"),
        alias="METRICFORGE_DUCKDB_PATH",
    )

    postgres_host: str = Field(default="localhost", alias="POSTGRES_HOST")
    postgres_port: int = Field(default=5432, alias="POSTGRES_PORT")
    postgres_db: str = Field(default="metricforge_src", alias="POSTGRES_DB")
    postgres_user: str = Field(default="metricforge", alias="POSTGRES_USER")
    postgres_password: str = Field(default="metricforge_dev", alias="POSTGRES_PASSWORD")

    anomaly_window_days: int = Field(default=7, alias="METRICFORGE_ANOMALY_WINDOW_DAYS")
    anomaly_z_threshold: float = Field(default=2.0, alias="METRICFORGE_ANOMALY_Z_THRESHOLD")

    seed_days: int = Field(default=90, alias="METRICFORGE_SEED_DAYS")
    random_seed: int = Field(default=42, alias="METRICFORGE_RANDOM_SEED")

    @property
    def postgres_dsn(self) -> str:
        """Return SQLAlchemy-compatible PostgreSQL connection URI."""
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )


def get_settings() -> MetricForgeSettings:
    """Instantiate and return settings."""
    return MetricForgeSettings()
