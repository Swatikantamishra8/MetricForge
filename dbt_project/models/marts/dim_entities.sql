with orders_entities as (
    select
        entity_id,
        entity_name,
        entity_type,
        region,
        segment,
        min(updated_at) as first_seen_at,
        row_number() over (
            partition by entity_id
            order by max(updated_at) desc
        ) as rn
    from {{ ref('stg_orders') }}
    group by entity_id, entity_name, entity_type, region, segment
)

select
    entity_id,
    entity_name,
    entity_type,
    region,
    segment,
    first_seen_at
from orders_entities
where rn = 1
