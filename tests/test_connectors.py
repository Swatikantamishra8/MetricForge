"""Tests for MySQL and REST API incremental source connectors."""

from __future__ import annotations

import sys
import types
from datetime import date, datetime, timezone

import pandas as pd

from pipeline.connectors import MySQLConnector, RestApiConnector
from pipeline.extract_load import TABLE_CONTRACTS


def test_mysql_connector_query_and_mocked_extract(monkeypatch) -> None:
    """Verify MySQLConnector generates incremental watermark SQL and validates rows."""
    contract = TABLE_CONTRACTS["orders"]
    wm = pd.Timestamp("2026-03-01T12:00:00Z")

    sql_incremental = MySQLConnector.build_query(contract, wm)
    assert "WHERE updated_at > :last_wm" in sql_incremental
    assert "ORDER BY updated_at ASC" in sql_incremental

    sql_full = MySQLConnector.build_query(contract, None)
    assert sql_full == "SELECT * FROM orders"

    sample_df = pd.DataFrame(
        [
            {
                "order_id": "ORD-101",
                "entity_id": "ENT-001",
                "entity_name": "North America Storefront",
                "entity_type": "ecommerce",
                "region": "NA",
                "segment": "B2C",
                "order_date": date(2026, 3, 2),
                "updated_at": datetime(2026, 3, 2, 10, 0, tzinfo=timezone.utc),
                "status": "completed",
                "category": "Electronics",
                "quantity": 2,
                "unit_price": 100.0,
                "total_amount": 200.0,
            }
        ]
    )

    class _DummyConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

    class _DummyEngine:
        def connect(self):
            return _DummyConn()

    fake_sqlalchemy = types.SimpleNamespace(
        create_engine=lambda _dsn: _DummyEngine(),
        text=lambda query: query,
    )
    monkeypatch.setitem(sys.modules, "sqlalchemy", fake_sqlalchemy)
    monkeypatch.setattr("pandas.read_sql_query", lambda *_args, **_kwargs: sample_df)

    connector = MySQLConnector("mysql+pymysql://user:pass@localhost:3306/db")
    extracted = connector.extract(contract, last_watermark=wm)
    assert len(extracted) == 1
    assert extracted.iloc[0]["order_id"] == "ORD-101"


def test_rest_api_connector_pagination_and_retries(monkeypatch) -> None:
    """Test RestApiConnector with cursor pagination, 429/503 retries, and watermark filter."""
    attempts = {"count": 0}
    records_page_1 = [
        {
            "order_id": "ORD-1",
            "entity_id": "ENT-001",
            "entity_name": "NA Store",
            "entity_type": "ecommerce",
            "region": "NA",
            "segment": "B2C",
            "order_date": "2026-03-01",
            "updated_at": "2026-03-01T10:00:00Z",
            "status": "completed",
            "category": "Electronics",
            "quantity": 1,
            "unit_price": 100.0,
            "total_amount": 100.0,
        }
    ]
    records_page_2 = [
        {
            "order_id": "ORD-2",
            "entity_id": "ENT-001",
            "entity_name": "NA Store",
            "entity_type": "ecommerce",
            "region": "NA",
            "segment": "B2C",
            "order_date": "2026-03-02",
            "updated_at": "2026-03-02T10:00:00Z",
            "status": "completed",
            "category": "Electronics",
            "quantity": 2,
            "unit_price": 50.0,
            "total_amount": 100.0,
        }
    ]

    class _FakeResponse:
        def __init__(
            self, status_code: int, payload: dict | None = None, headers: dict | None = None
        ):
            self.status_code = status_code
            self._payload = payload or {}
            self.headers = headers or {}

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                raise RuntimeError(f"HTTP {self.status_code}")

        def json(self) -> dict:
            return self._payload

    def _fake_get(
        self,
        url: str,
        params: dict | None = None,
        headers: dict | None = None,
        timeout: float = 15.0,
    ):
        assert headers and headers.get("Authorization") == "Bearer test-token"
        attempts["count"] += 1
        if attempts["count"] == 1:
            return _FakeResponse(429, headers={"Retry-After": "0"})
        if attempts["count"] == 2:
            return _FakeResponse(503)

        cursor = (params or {}).get("cursor")
        if cursor is None:
            return _FakeResponse(200, {"items": records_page_1, "next_cursor": "page2"})
        return _FakeResponse(200, {"items": records_page_2, "next_cursor": None})

    monkeypatch.setattr("requests.Session.get", _fake_get)

    connector = RestApiConnector(
        base_url="http://mock-erp.local",
        token="test-token",
        pagination_mode="cursor",
        page_size=1,
        max_retries=3,
        backoff_base_seconds=0.001,
    )
    df = connector.extract(TABLE_CONTRACTS["orders"])
    assert len(df) == 2
    assert list(df["order_id"]) == ["ORD-1", "ORD-2"]
    assert attempts["count"] == 4

    # Watermark filter excludes ORD-1
    wm = pd.Timestamp("2026-03-01T12:00:00Z")
    df_inc = connector.extract(TABLE_CONTRACTS["orders"], last_watermark=wm)
    assert list(df_inc["order_id"]) == ["ORD-2"]
