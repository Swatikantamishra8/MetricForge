with source as (
    select * from {{ source('raw_ops', 'inventory_movements') }}
),

cleaned as (
    select
        cast(movement_id as varchar) as movement_id,
        cast(entity_id as varchar) as entity_id,
        cast(movement_date as date) as movement_date,
        cast(updated_at as timestamptz) as updated_at,
        upper(trim(cast(warehouse as varchar))) as warehouse,
        lower(trim(cast(movement_type as varchar))) as movement_type,
        cast(quantity_delta as double) as quantity_delta,
        cast(unit_cost as double) as unit_cost,
        cast(quantity_delta as double) * cast(unit_cost as double) as movement_value
    from source
    where movement_id is not null
      and entity_id is not null
)

select * from cleaned
