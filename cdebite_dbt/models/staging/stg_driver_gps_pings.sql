-- 1:1 with raw.driver_gps_pings: trim/cast/standardise, dedupe on ping_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'driver_gps_pings') }}
),

ranked as (
    select *, row_number() over (partition by ping_id order by received_at desc nulls last, _loaded_at desc) as _rn
    from src
    where ping_id is not null
)

select
    cast({{ clean_text('ping_id') }} as varchar(64)) as ping_id,
    cast({{ clean_text('courier_id') }} as varchar(64)) as courier_id,
    cast({{ clean_text('order_id') }} as varchar(64)) as order_id,
    cast(ping_timestamp as timestamp) as ping_timestamp,
    cast(received_at as timestamp) as received_at,
    cast(latitude as double precision) as latitude,
    cast(longitude as double precision) as longitude,
    cast(speed_kmh as double precision) as speed_kmh,
    cast(heading_deg as double precision) as heading_deg,
    cast(accuracy_m as double precision) as accuracy_m,
    lower({{ clean_text('courier_status') }}) as courier_status,
    cast(battery_pct as double precision) as battery_pct
from ranked
where _rn = 1
