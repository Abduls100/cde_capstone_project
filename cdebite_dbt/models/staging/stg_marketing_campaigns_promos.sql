-- 1:1 with raw.marketing_campaigns_promos: trim/cast/standardise, dedupe on campaign_promo_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'marketing_campaigns_promos') }}
),

ranked as (
    select *, row_number() over (partition by campaign_promo_id order by _loaded_at desc) as _rn
    from src
    where campaign_promo_id is not null
)

select
    cast({{ clean_text('campaign_promo_id') }} as varchar(64)) as campaign_promo_id,
    {{ clean_text('campaign_name') }} as campaign_name,
    upper({{ clean_text('promo_code') }}) as promo_code,
    lower({{ clean_text('discount_type') }}) as discount_type,
    {{ safe_numeric('discount_value') }} as discount_value,
    {{ safe_numeric('min_order_subtotal') }} as min_order_subtotal,
    {{ safe_date('start_date') }} as start_date,
    {{ safe_date('end_date') }} as end_date,
    {{ clean_text('target_city') }} as target_city,
    case when ({{ clean_text('discount_value') }} is not null and {{ safe_numeric('discount_value') }} is null)
      or ({{ clean_text('min_order_subtotal') }} is not null and {{ safe_numeric('min_order_subtotal') }} is null)
      or ({{ clean_text('start_date') }} is not null and {{ safe_date('start_date') }} is null)
      or ({{ clean_text('end_date') }} is not null and {{ safe_date('end_date') }} is null) then true else false end as has_parse_error
from ranked
where _rn = 1
