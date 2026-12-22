-- 1:1 with raw.couriers: trim/cast/standardise, dedupe on courier_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'couriers') }}
),

ranked as (
    select *, row_number() over (partition by courier_id order by created_at desc nulls last, _loaded_at desc) as _rn
    from src
    where courier_id is not null
)

select
    cast({{ clean_text('courier_id') }} as varchar(64)) as courier_id,
    initcap({{ clean_text('full_name') }}) as full_name,
    {{ clean_phone('phone_number') }} as phone_number,
    initcap({{ clean_text('city') }}) as city,
    lower({{ clean_text('vehicle_type') }}) as vehicle_type,
    cast(created_at as timestamp) as created_at
from ranked
where _rn = 1
