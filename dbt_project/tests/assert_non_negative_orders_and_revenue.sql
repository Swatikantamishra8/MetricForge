-- Singular dbt test: daily orders and revenue must never be negative
select
    metric_key,
    metric_date,
    entity_id,
    total_orders,
    gross_revenue
from {{ ref('fct_daily_metrics') }}
where total_orders < 0
   or gross_revenue < 0
   or completed_orders > total_orders
