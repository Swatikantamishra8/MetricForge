-- Singular dbt test: telemetry latency/error rates and order completion counts must stay within valid bounds
select
    metric_key,
    metric_date,
    entity_id,
    avg_latency_ms,
    error_rate_pct,
    completed_orders,
    total_orders
from {{ ref('fct_daily_metrics') }}
where avg_latency_ms < 0
   or error_rate_pct < 0
   or error_rate_pct > 100
   or completed_orders > total_orders
