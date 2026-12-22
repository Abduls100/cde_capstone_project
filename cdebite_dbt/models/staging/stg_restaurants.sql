-- 1:1 with raw.restaurants: trim/cast/standardise, dedupe on restaurant_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'restaurants') }}
),

ranked as (
    select *, row_number() over (partition by restaurant_id order by updated_at desc nulls last, _loaded_at desc) as _rn
    from src
    where restaurant_id is not null
)

select
    cast({{ clean_text('restaurant_id') }} as varchar(64)) as restaurant_id,
    {{ clean_text('restaurant_name') }} as restaurant_name,
    lower({{ clean_text('cuisine_type') }}) as cuisine_type,
    initcap({{ clean_text('city') }}) as city,
    {{ clean_text('street_address') }} as street_address,
    cast(latitude as double precision) as latitude,
    cast(longitude as double precision) as longitude,
    cast(avg_prep_time_mins as numeric(12,2)) as avg_prep_time_mins,
    cast(is_active as boolean) as is_active,
    cast(created_at as timestamp) as created_at,
    cast(updated_at as timestamp) as updated_at
from ranked
where _rn = 1
