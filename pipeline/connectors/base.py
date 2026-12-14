"""Base connector abstractions, schema validation, local, and SQL connectors."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass
from pathlib import Path

import pandas as pd


class SchemaValidationError(ValueError):
    """Raised when an extracted source batch violates its schema contract."""


@dataclass(frozen=True)
class TableContract:
    """Schema and incremental loading contract for a raw operational table."""

    name: str
    primary_key: str
    watermark_col: str
    columns: dict[str, str]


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


class BaseConnector(ABC):
    """Abstract base class for MetricForge incremental operational source connectors."""

    @abstractmethod
    def extract(
        self,
        contract: TableContract,
        last_watermark: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        """Extract and schema-validate records newer than `last_watermark`."""


class LocalConnector(BaseConnector):
    """Extracts operational tables from local Parquet (preferred) or CSV staging files."""

    def __init__(self, staging_dir: Path) -> None:
        self.staging_dir = staging_dir

    def extract(
        self,
        contract: TableContract,
        last_watermark: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        parquet_file = self.staging_dir / f"{contract.name}.parquet"
        csv_file = self.staging_dir / f"{contract.name}.csv"

        if parquet_file.exists():
            df = pd.read_parquet(parquet_file)
        elif csv_file.exists():
            df = pd.read_csv(csv_file)
        else:
            raise FileNotFoundError(
                f"No staging file found for '{contract.name}' in {self.staging_dir} "
                f"(expected {parquet_file.name} or {csv_file.name})."
            )

        validated = validate_dataframe(contract, df)
        if last_watermark is not None and not validated.empty:
            validated = validated[validated[contract.watermark_col] > last_watermark].copy()
        return validated


class SQLAlchemyConnector(BaseConnector):
    """Shared incremental SQL extractor backed by SQLAlchemy."""

    def __init__(self, dsn: str) -> None:
        self.dsn = dsn

    @staticmethod
    def build_query(contract: TableContract, last_watermark: pd.Timestamp | None) -> str:
        """Build parameterized incremental SQL query string."""
        if last_watermark is not None:
            return (
                f"SELECT * FROM {contract.name} "
                f"WHERE {contract.watermark_col} > :last_wm "
                f"ORDER BY {contract.watermark_col} ASC"
            )
        return f"SELECT * FROM {contract.name}"

    def extract(
        self,
        contract: TableContract,
        last_watermark: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        from sqlalchemy import create_engine, text

        engine = create_engine(self.dsn)
        sql = self.build_query(contract, last_watermark)
        with engine.connect() as conn:
            if last_watermark is not None:
                df = pd.read_sql_query(
                    text(sql),
                    con=conn,
                    params={"last_wm": last_watermark.to_pydatetime()},
                )
            else:
                df = pd.read_sql_query(text(sql), con=conn)

        return validate_dataframe(contract, df)


class PostgresConnector(SQLAlchemyConnector):
    """Incremental connector for PostgreSQL operational databases."""
