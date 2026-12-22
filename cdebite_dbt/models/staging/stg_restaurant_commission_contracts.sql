-- 1:1 with raw.restaurant_commission_contracts: trim/cast/standardise, dedupe on contract_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'restaurant_commission_contracts') }}
),

ranked as (
    select *, row_number() over (partition by contract_id order by _loaded_at desc) as _rn
    from src
    where contract_id is not null
)

select
    cast({{ clean_text('contract_id') }} as varchar(64)) as contract_id,
    cast({{ clean_text('restaurant_id') }} as varchar(64)) as restaurant_id,
    {{ clean_text('restaurant_name') }} as restaurant_name,
    {{ safe_numeric('commission_pct') }} as commission_pct,
    {{ safe_numeric('onboarding_fee') }} as onboarding_fee,
    {{ safe_date('effective_from') }} as effective_from,
    {{ safe_date('effective_to') }} as effective_to,
    case when ({{ clean_text('commission_pct') }} is not null and {{ safe_numeric('commission_pct') }} is null)
      or ({{ clean_text('onboarding_fee') }} is not null and {{ safe_numeric('onboarding_fee') }} is null)
      or ({{ clean_text('effective_from') }} is not null and {{ safe_date('effective_from') }} is null)
      or ({{ clean_text('effective_to') }} is not null and {{ safe_date('effective_to') }} is null) then true else false end as has_parse_error
from ranked
where _rn = 1
