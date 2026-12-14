"""MySQL incremental operational database connector."""

from __future__ import annotations

from pipeline.connectors.base import SQLAlchemyConnector


class MySQLConnector(SQLAlchemyConnector):
    """Incremental connector for MySQL operational databases via PyMySQL."""
