# MetricForge Technical Specification (Phase 1)

This document defines the data architecture, incremental ELT contract, dbt Star Schema design, and statistical anomaly detection methodology used in MetricForge.

---

## 1. Data Architecture

MetricForge follows a three-layer Medallion-inspired analytical layout inside a single DuckDB database (`data/metricforge.duckdb`):

1. **Raw Layer (`raw` schema)**
   - Populated by `pipeline/extract_load.py` using pluggable connectors in `pipeline/connectors/` (`local`, `postgres`, `mysql`, `rest_api`).
   - Supports `--dry-run` (schema validation & pending counts with zero DuckDB writes), `--json-summary`, and `--tenant <org_id>` isolated storage (`data/tenants/<org_id>/metricforge.duckdb`).
   - Tracks incremental extraction state in `raw._etl_watermarks` (`table_name`, `last_watermark`, `rows_loaded`, `updated_at`) so re-runs only ingest records newer than the stored watermark.
2. **Staging Layer (`staging` schema via dbt views)**
   - `stg_orders`: Standardized types, normalized statuses (`completed`, `pending`, `cancelled`, `refunded`), and validated positive/non-null financial fields.
   - `stg_inventory_movements`: Cleaned warehouse inbound/outbound/adjustment stock movements with standardized `movement_date`.
   - `stg_system_activity`: Service telemetry events including latency (`latency_ms`), request volume, and error flags (`is_error`).
3. **Marts Layer (`marts` schema via dbt tables + anomaly module)**
   - Star Schema dimensional model (`dim_entities`, `fct_daily_metrics`) plus `mart_anomalies`.

---

## 2. Source & Staging Contracts

Every table extracted by `pipeline/extract_load.py` is validated against an explicit column & dtype contract before writing to DuckDB:

| Table | Primary Key | Watermark Column | Key Columns |
| :--- | :--- | :--- | :--- |
| `orders` | `order_id` | `updated_at` | `order_id`, `entity_id`, `order_date`, `updated_at`, `status`, `region`, `category`, `quantity`, `unit_price`, `total_amount` |
| `inventory_movements` | `movement_id` | `updated_at` | `movement_id`, `entity_id`, `movement_date`, `updated_at`, `warehouse`, `movement_type`, `quantity_delta`, `unit_cost` |
| `system_activity` | `event_id` | `event_timestamp` | `event_id`, `entity_id`, `event_date`, `event_timestamp`, `service_name`, `status_code`, `latency_ms`, `request_count`, `error_count` |

### Incremental Load Behavior
- On initial load (table absent or watermark missing), all rows are ingested and deduplicated by primary key.
- On subsequent runs, rows where `watermark_col > last_watermark` are extracted, staged in DuckDB, and upserted (`DELETE` matching PKs + `INSERT`) to guarantee idempotency even with late-arriving updates.

---

## 3. Star Schema Design (`dbt_project/models/marts/`)

```mermaid
erDiagram
    DIM_ENTITIES ||--o{ FCT_DAILY_METRICS : "entity_id"
    FCT_DAILY_METRICS ||--o{ MART_ANOMALIES : "(metric_date, entity_id, metric_name)"

    DIM_ENTITIES {
        varchar entity_id PK
        varchar entity_name
        varchar entity_type
        varchar region
        varchar segment
        timestamp first_seen_at
    }

    FCT_DAILY_METRICS {
        varchar metric_key PK
        date metric_date
        varchar entity_id FK
        bigint total_orders
        bigint completed_orders
        double gross_revenue
        double net_inventory_delta
        bigint stock_movements_count
        bigint total_requests
        bigint total_errors
        double error_rate_pct
        double avg_latency_ms
    }

    MART_ANOMALIES {
        varchar anomaly_id PK
        date metric_date
        varchar entity_id FK
        varchar metric_name
        double metric_value
        double rolling_mean_7d
        double rolling_std_7d
        double z_score
        varchar direction
        varchar severity
        boolean is_anomaly
        timestamp detected_at
    }
```

### Design Choices
- **Grain of `fct_daily_metrics`**: One row per `(metric_date, entity_id)`, coalescing daily order metrics, daily inventory movement deltas, and daily service telemetry into a unified fact table.
- **Conformed Dimension (`dim_entities`)**: Unifies operational business units/channels (`ENT-001` .. `ENT-006`) across ERP orders, warehouse movements, and platform services so executives can slice financial, supply-chain, and reliability KPIs on one axis.

---

## 4. Anomaly Detection Methodology (`analytics/anomaly_detector.py`)

Anomaly detection operates on the time series in `marts.fct_daily_metrics` for configured KPIs (`gross_revenue`, `total_orders`, `net_inventory_delta`, `error_rate_pct`, `avg_latency_ms`):

1. **Sorting & Grouping**: For each `(entity_id, metric_name)` series, observations are ordered chronologically by `metric_date`.
2. **Causal 7-Day Rolling Baseline**:
   To avoid contaminating the baseline with the current day's spike/drop, the rolling window uses the **prior $W = 7$ days** (`shift(1)` followed by `rolling(window=7, min_periods=3)`):
   $$\mu_t = \frac{1}{n} \sum_{i=t-W}^{t-1} x_i, \qquad \sigma_t = \sqrt{\frac{1}{n-1} \sum_{i=t-W}^{t-1} (x_i - \mu_t)^2}$$
3. **Z-Score Calculation**:
   $$z_t = \frac{x_t - \mu_t}{\sigma_t}$$
   If $\sigma_t = 0$ (flat historical series) or fewer than `min_periods=3` prior days exist, $z_t$ is safely set to `0.0` (or `NULL` when insufficient history) to avoid division-by-zero errors.
4. **Classification & Severity**:
   - `is_anomaly = abs(z_score) >= threshold` (default threshold: `2.0`).
   - `direction`: `'spike'` when $z_t > 0$, `'drop'` when $z_t < 0$, else `'normal'`.
   - `severity`: `'critical'` when $|z_t| \ge 3.0$, `'warning'` when $2.0 \le |z_t| < 3.0$, else `'normal'`.
5. **Output**: Persisted to `marts.mart_anomalies` in DuckDB so Streamlit and downstream alerting hooks (`analytics/alerts.py`) can query it directly.
6. **Alternative Scoring & Seasonality (`--method`, `--day-of-week-seasonal`)**:
   - `zscore`: rolling mean and sample standard deviation (`ddof=1`).
   - `mad`: rolling median and scaled Median Absolute Deviation ($1.4826 \times \text{median}(|x - \tilde{x}|)$).
   - `ewma`: exponentially weighted moving average and standard deviation.
   - `--day-of-week-seasonal`: computes baselines grouped by `(entity_id, day_of_week)` so predictable weekend dips do not trigger false positives.

---

## 5. Singular dbt Data Quality Bounds (`dbt_project/tests/`)

- `assert_non_negative_orders_and_revenue.sql`: Verifies `total_orders >= 0`, `gross_revenue >= 0`, and `completed_orders <= total_orders`.
- `assert_telemetry_and_order_bounds.sql`: Verifies `avg_latency_ms >= 0`, `error_rate_pct BETWEEN 0 AND 100`, and `completed_orders <= total_orders`.
