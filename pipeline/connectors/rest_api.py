"""Generic REST API pagination connector with retry and exponential backoff."""

from __future__ import annotations

import logging
import time
from typing import Any, Literal

import pandas as pd
import requests

from pipeline.connectors.base import BaseConnector, TableContract, validate_dataframe

logger = logging.getLogger("metricforge.connectors.rest_api")


class RestApiConnector(BaseConnector):
    """Extracts operational JSON payloads from paginated REST endpoints.

    Supports cursor (`?cursor=...&limit=...` reading `next_cursor`) and offset
    (`?offset=...&limit=...`) pagination, exponential backoff on HTTP 429 / 5xx,
    and JSON-to-DataFrame flattening with incremental watermark filtering.
    """

    def __init__(
        self,
        base_url: str,
        token: str | None = None,
        pagination_mode: Literal["cursor", "offset"] = "cursor",
        page_size: int = 200,
        max_retries: int = 3,
        backoff_base_seconds: float = 0.25,
        timeout_seconds: float = 15.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.pagination_mode = pagination_mode
        self.page_size = page_size
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self.timeout_seconds = timeout_seconds

    def _headers(self) -> dict[str, str]:
        headers = {"Accept": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        return headers

    def _request_page(
        self,
        session: requests.Session,
        url: str,
        params: dict[str, Any],
    ) -> dict[str, Any] | list[dict[str, Any]]:
        """Execute GET request with exponential backoff on 429 and 5xx errors."""
        for attempt in range(self.max_retries + 1):
            resp = session.get(
                url,
                params=params,
                headers=self._headers(),
                timeout=self.timeout_seconds,
            )
            if resp.status_code == 429 or 500 <= resp.status_code < 600:
                if attempt >= self.max_retries:
                    resp.raise_for_status()
                retry_after = resp.headers.get("Retry-After")
                delay = (
                    float(retry_after)
                    if retry_after and retry_after.replace(".", "", 1).isdigit()
                    else self.backoff_base_seconds * (2**attempt)
                )
                logger.warning(
                    "HTTP %s from %s; retrying in %.2fs (attempt %d/%d)",
                    resp.status_code,
                    url,
                    delay,
                    attempt + 1,
                    self.max_retries,
                )
                time.sleep(delay)
                continue

            resp.raise_for_status()
            return resp.json()
        raise RuntimeError(f"Exhausted retries requesting {url}")

    def extract(
        self,
        contract: TableContract,
        last_watermark: pd.Timestamp | None = None,
    ) -> pd.DataFrame:
        endpoint = f"{self.base_url}/{contract.name}"
        all_records: list[dict[str, Any]] = []
        cursor: str | None = None
        offset = 0

        with requests.Session() as session:
            while True:
                params: dict[str, Any] = {"limit": self.page_size}
                if last_watermark is not None:
                    params["since"] = last_watermark.isoformat()
                if self.pagination_mode == "cursor" and cursor is not None:
                    params["cursor"] = cursor
                elif self.pagination_mode == "offset":
                    params["offset"] = offset

                payload = self._request_page(session, endpoint, params)
                if isinstance(payload, list):
                    records = payload
                    next_cursor = None
                else:
                    records = payload.get("items") or payload.get("data") or []
                    next_cursor = payload.get("next_cursor")

                if not records:
                    break
                all_records.extend(records)

                if self.pagination_mode == "cursor":
                    if not next_cursor:
                        break
                    cursor = str(next_cursor)
                else:
                    if len(records) < self.page_size:
                        break
                    offset += len(records)

        if not all_records:
            return pd.DataFrame(columns=list(contract.columns.keys()))

        flat_df = pd.json_normalize(all_records)
        validated = validate_dataframe(contract, flat_df)
        if last_watermark is not None and not validated.empty:
            validated = validated[validated[contract.watermark_col] > last_watermark].copy()
        return validated
