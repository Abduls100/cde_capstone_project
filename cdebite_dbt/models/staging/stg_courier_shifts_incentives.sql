-- 1:1 with raw.courier_shifts_incentives: trim/cast/standardise, dedupe on shift_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'courier_shifts_incentives') }}
),

ranked as (
    select *, row_number() over (partition by shift_id order by _loaded_at desc) as _rn
    from src
    where shift_id is not null
)

select
    cast({{ clean_text('shift_id') }} as varchar(64)) as shift_id,
    cast({{ clean_text('courier_id') }} as varchar(64)) as courier_id,
    initcap({{ clean_text('city') }}) as city,
    lower({{ clean_text('vehicle_type') }}) as vehicle_type,
    {{ safe_timestamp('shift_start_ts') }} as shift_start_ts,
    {{ safe_timestamp('shift_end_ts') }} as shift_end_ts,
    {{ safe_numeric('base_hourly_rate') }} as base_hourly_rate,
    {{ safe_numeric('peak_bonus_per_order') }} as peak_bonus_per_order,
    case when ({{ clean_text('shift_start_ts') }} is not null and {{ safe_timestamp('shift_start_ts') }} is null)
      or ({{ clean_text('shift_end_ts') }} is not null and {{ safe_timestamp('shift_end_ts') }} is null)
      or ({{ clean_text('base_hourly_rate') }} is not null and {{ safe_numeric('base_hourly_rate') }} is null)
      or ({{ clean_text('peak_bonus_per_order') }} is not null and {{ safe_numeric('peak_bonus_per_order') }} is null) then true else false end as has_parse_error
from ranked
where _rn = 1
