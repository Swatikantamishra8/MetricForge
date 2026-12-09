with source as (
    select * from {{ source('raw_ops', 'system_activity') }}
),

cleaned as (
    select
        cast(event_id as varchar) as event_id,
        cast(entity_id as varchar) as entity_id,
        cast(event_date as date) as event_date,
        cast(event_timestamp as timestamptz) as event_timestamp,
        lower(trim(cast(service_name as varchar))) as service_name,
        cast(status_code as integer) as status_code,
        cast(latency_ms as double) as latency_ms,
        cast(request_count as bigint) as request_count,
        cast(error_count as bigint) as error_count,
        case
            when cast(status_code as integer) >= 500 then true
            else false
        end as is_server_error
    from source
    where event_id is not null
      and entity_id is not null
)

select * from cleaned
