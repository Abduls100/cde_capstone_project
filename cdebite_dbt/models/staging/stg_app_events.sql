-- 1:1 with raw.app_events: trim/cast/standardise, dedupe on event_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'app_events') }}
),

ranked as (
    select *, row_number() over (partition by event_id order by ingested_at desc nulls last, _loaded_at desc) as _rn
    from src
    where event_id is not null
)

select
    cast({{ clean_text('event_id') }} as varchar(64)) as event_id,
    cast({{ clean_text('session_id') }} as varchar(64)) as session_id,
    cast({{ clean_text('user_id') }} as varchar(64)) as user_id,
    cast({{ clean_text('order_id') }} as varchar(64)) as order_id,
    cast({{ clean_text('restaurant_id') }} as varchar(64)) as restaurant_id,
    lower({{ clean_text('event_name') }}) as event_name,
    cast(event_timestamp as timestamp) as event_timestamp,
    cast(ingested_at as timestamp) as ingested_at,
    upper({{ clean_text('promo_code') }}) as promo_code,
    lower({{ clean_text('device_platform') }}) as device_platform,
    {{ clean_text('app_version') }} as app_version,
    initcap({{ clean_text('city') }}) as city,
    event_properties as event_properties
from ranked
where _rn = 1
