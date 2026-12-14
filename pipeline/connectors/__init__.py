"""Pluggable source connectors for MetricForge ELT."""

from __future__ import annotations

from pipeline.config import MetricForgeSettings
from pipeline.connectors.base import (
    BaseConnector,
    LocalConnector,
    PostgresConnector,
    SchemaValidationError,
    SQLAlchemyConnector,
    TableContract,
    validate_dataframe,
)
from pipeline.connectors.mysql import MySQLConnector
from pipeline.connectors.rest_api import RestApiConnector


def get_connector(source: str, settings: MetricForgeSettings) -> BaseConnector:
    """Instantiate the source connector corresponding to `source`."""
    if source == "local":
        return LocalConnector(settings.staging_dir)
    if source == "postgres":
        return PostgresConnector(settings.postgres_dsn)
    if source == "mysql":
        return MySQLConnector(settings.mysql_dsn)
    if source == "rest_api":
        return RestApiConnector(
            base_url=settings.rest_api_base_url,
            token=settings.rest_api_token,
            pagination_mode=settings.rest_api_pagination_mode,
            page_size=settings.rest_api_page_size,
        )
    raise ValueError(
        f"Unsupported source mode: {source!r}. "
        "Expected 'local', 'postgres', 'mysql', or 'rest_api'."
    )


__all__ = [
    "BaseConnector",
    "LocalConnector",
    "MySQLConnector",
    "PostgresConnector",
    "RestApiConnector",
    "SQLAlchemyConnector",
    "SchemaValidationError",
    "TableContract",
    "get_connector",
    "validate_dataframe",
]
