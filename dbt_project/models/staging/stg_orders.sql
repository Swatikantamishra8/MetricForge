with source as (
    select * from {{ source('raw_ops', 'orders') }}
),

cleaned as (
    select
        cast(order_id as varchar) as order_id,
        cast(entity_id as varchar) as entity_id,
        trim(cast(entity_name as varchar)) as entity_name,
        lower(trim(cast(entity_type as varchar))) as entity_type,
        upper(trim(cast(region as varchar))) as region,
        upper(trim(cast(segment as varchar))) as segment,
        cast(order_date as date) as order_date,
        cast(updated_at as timestamptz) as updated_at,
        lower(trim(cast(status as varchar))) as order_status,
        trim(cast(category as varchar)) as category,
        cast(quantity as bigint) as quantity,
        cast(unit_price as double) as unit_price,
        cast(total_amount as double) as total_amount,
        case
            when lower(trim(cast(status as varchar))) = 'completed' then 1
            else 0
        end as is_completed,
        case
            when lower(trim(cast(status as varchar))) = 'completed' then cast(total_amount as double)
            else 0.0
        end as completed_revenue
    from source
    where order_id is not null
      and entity_id is not null
)

select * from cleaned
