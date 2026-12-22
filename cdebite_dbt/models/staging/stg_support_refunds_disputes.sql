-- 1:1 with raw.support_refunds_disputes: trim/cast/standardise, dedupe on ticket_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'support_refunds_disputes') }}
),

ranked as (
    select *, row_number() over (partition by ticket_id order by _loaded_at desc) as _rn
    from src
    where ticket_id is not null
)

select
    cast({{ clean_text('ticket_id') }} as varchar(64)) as ticket_id,
    cast({{ clean_text('order_id') }} as varchar(64)) as order_id,
    lower({{ clean_text('reason') }}) as reason,
    {{ safe_numeric('refund_amount') }} as refund_amount,
    lower({{ clean_text('status') }}) as status,
    {{ safe_timestamp('created_at') }} as created_at,
    case when ({{ clean_text('refund_amount') }} is not null and {{ safe_numeric('refund_amount') }} is null)
      or ({{ clean_text('created_at') }} is not null and {{ safe_timestamp('created_at') }} is null) then true else false end as has_parse_error
from ranked
where _rn = 1
