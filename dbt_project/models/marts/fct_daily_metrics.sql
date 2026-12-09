with orders_daily as (
    select
        order_date as metric_date,
        entity_id,
        count(*) as total_orders,
        sum(is_completed) as completed_orders,
        round(sum(completed_revenue), 2) as gross_revenue
    from {{ ref('stg_orders') }}
    group by 1, 2
),

inventory_daily as (
    select
        movement_date as metric_date,
        entity_id,
        round(sum(quantity_delta), 2) as net_inventory_delta,
        count(*) as stock_movements_count
    from {{ ref('stg_inventory_movements') }}
    group by 1, 2
),

activity_daily as (
    select
        event_date as metric_date,
        entity_id,
        sum(request_count) as total_requests,
        sum(error_count) as total_errors,
        round(avg(latency_ms), 2) as avg_latency_ms
    from {{ ref('stg_system_activity') }}
    group by 1, 2
),

spine as (
    select metric_date, entity_id from orders_daily
    union
    select metric_date, entity_id from inventory_daily
    union
    select metric_date, entity_id from activity_daily
),

joined as (
    select
        cast(s.metric_date as varchar) || '_' || s.entity_id as metric_key,
        s.metric_date,
        s.entity_id,
        coalesce(o.total_orders, 0) as total_orders,
        coalesce(o.completed_orders, 0) as completed_orders,
        coalesce(o.gross_revenue, 0.0) as gross_revenue,
        coalesce(i.net_inventory_delta, 0.0) as net_inventory_delta,
        coalesce(i.stock_movements_count, 0) as stock_movements_count,
        coalesce(a.total_requests, 0) as total_requests,
        coalesce(a.total_errors, 0) as total_errors,
        case
            when coalesce(a.total_requests, 0) > 0
                then round((coalesce(a.total_errors, 0) * 100.0) / a.total_requests, 4)
            else 0.0
        end as error_rate_pct,
        coalesce(a.avg_latency_ms, 0.0) as avg_latency_ms
    from spine s
    left join orders_daily o
        on s.metric_date = o.metric_date and s.entity_id = o.entity_id
    left join inventory_daily i
        on s.metric_date = i.metric_date and s.entity_id = i.entity_id
    left join activity_daily a
        on s.metric_date = a.metric_date and s.entity_id = a.entity_id
)

select * from joined
