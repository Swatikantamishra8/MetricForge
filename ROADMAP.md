# MetricForge Open-Source Roadmap

This roadmap lists **10 tiered contributor issues** designed for open-source contribution programs (**KWoC**, **GSSoC**, **GSoC**) and community maintainers. To claim an issue, comment on the corresponding GitHub Issue (or open one referencing the title below).

---

## Good First Issues (Beginner)

### 1. `[Good First Issue]` Add Dark/Light KPI Theme Toggle & Date Presets in Streamlit Dashboard
- **Area:** `dashboard/app.py`
- **Summary:** Add quick date-range preset buttons (`Last 7D`, `Last 30D`, `Last 90D`, `All Time`) and improved formatting for currency/percentage KPI deltas in the Streamlit sidebar.
- **Acceptance Criteria:**
  - Preset selector updates all charts, KPI cards, and CSV export datasets.
  - Unit or smoke test verifies filter helpers work on empty DataFrames without crashing.

### 2. `[Good First Issue]` Add Custom Singular dbt Tests for Inventory & Latency Sanity Bounds
- **Area:** `dbt_project/tests/`
- **Summary:** Implement singular dbt SQL tests ensuring `avg_latency_ms >= 0`, `error_rate_pct BETWEEN 0 AND 100`, and `completed_orders <= total_orders`.
- **Acceptance Criteria:**
  - Tests placed in `dbt_project/tests/` pass on seeded datasets via `dbt test`.
  - Documented in `SPEC.md`.

### 3. `[Good First Issue]` Add CLI `--dry-run` and JSON Summary Report to `extract_load.py`
- **Area:** `pipeline/extract_load.py`
- **Summary:** Support `--dry-run` (validates source schemas and reports pending incremental row counts without mutating DuckDB) and `--json-summary` output for CI/cron observability.
- **Acceptance Criteria:**
  - `pytest` test confirms `--dry-run` performs zero writes to DuckDB.

---

## Intermediate Issues

### 4. `[Intermediate]` Build MySQL Incremental Source Connector
- **Area:** `pipeline/connectors/`
- **Summary:** Refactor `extract_load.py` to support a pluggable `BaseConnector` interface and implement a `MySQLConnector` (using `pymysql` or `mysql-connector-python`) with watermark-based incremental extraction.
- **Acceptance Criteria:**
  - `METRICFORGE_SOURCE_MODE=mysql` supported cleanly via config and CLI.
  - Mocked unit tests verify watermark query generation and schema validation.

### 5. `[Intermediate]` Build Generic REST API Pagination Connector (ERP / SaaS Webhook Ingestion)
- **Area:** `pipeline/connectors/`
- **Summary:** Implement a configurable REST API extractor supporting cursor/offset pagination, retry with exponential backoff, and JSON-to-Arrow flattening into DuckDB `raw` tables.
- **Acceptance Criteria:**
  - Works against a mock HTTP test server in `pytest`.
  - Handles rate-limit (`429`) and transient (`5xx`) responses gracefully.

### 6. `[Intermediate]` Slack & Telegram Anomaly Alert Dispatcher
- **Area:** `analytics/alerts.py`
- **Summary:** Create an alerting module that reads newly detected `critical` and `warning` anomalies from `marts.mart_anomalies` and dispatches formatted Markdown/Block Kit notifications to Slack Incoming Webhooks and Telegram Bot APIs.
- **Acceptance Criteria:**
  - Supports `--channel slack|telegram` and deduplicates already-alerted `anomaly_id` rows.
  - Includes mocked HTTP payload tests in `tests/`.

### 7. `[Intermediate]` Executive PDF Report Export
- **Area:** `dashboard/app.py`, `analytics/report_generator.py`
- **Summary:** Generate a downloadable weekly executive PDF summary (using `weasyprint` or `reportlab`) containing top KPI metrics, entity performance tables, and active anomalies.
- **Acceptance Criteria:**
  - Download button in Streamlit exports a valid multi-section PDF.
  - CLI command `python analytics/report_generator.py --output report.pdf` works headless.

---

## Advanced Issues

### 8. `[Advanced]` Airflow & Prefect Orchestration Templates (DAGs / Flows)
- **Area:** `orchestration/`
- **Summary:** Provide production-ready orchestration definitions for both Apache Airflow (`DAG`) and Prefect (`@flow`) that run `extract_load` -> `dbt run` -> `dbt test` -> `anomaly_detector` -> `alerts` with retries and task-level logging.
- **Acceptance Criteria:**
  - Validated DAG/flow syntax tests in CI.
  - Step-by-step deployment guide in `README.md` or `docs/orchestration.md`.

### 9. `[Advanced]` Seasonal & Day-of-Week Aware Anomaly Detection (EWMA + Robust MAD)
- **Area:** `analytics/anomaly_detector.py`
- **Summary:** Extend the 7-day rolling Z-score detector with optional day-of-week seasonality adjustment and Median Absolute Deviation (MAD) / EWMA scoring (`--method zscore|mad|ewma`) to reduce false positives on weekend dips.
- **Acceptance Criteria:**
  - Benchmark test comparing precision/recall on synthetic weekend seasonality + injected spikes.
  - Backward-compatible `marts.mart_anomalies` schema.

### 10. `[Advanced]` Multi-Tenant Workspace & DuckDB Snapshot / S3 Backup Sync
- **Area:** `pipeline/`, `dashboard/`
- **Summary:** Add support for isolated tenant schemas/databases (`--tenant <org_id>`) and optional S3/MinIO Parquet export & DuckDB snapshot backups for disaster recovery.
- **Acceptance Criteria:**
  - End-to-end test using local filesystem or MinIO mock verifying snapshot backup & restore.
