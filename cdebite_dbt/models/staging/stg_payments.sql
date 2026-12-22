-- 1:1 with raw.payments: trim/cast/standardise, dedupe on payment_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'payments') }}
),

ranked as (
    select *, row_number() over (partition by payment_id order by updated_at desc nulls last, _loaded_at desc) as _rn
    from src
    where payment_id is not null
)

select
    cast({{ clean_text('payment_id') }} as varchar(64)) as payment_id,
    cast({{ clean_text('order_id') }} as varchar(64)) as order_id,
    lower({{ clean_text('payment_method') }}) as payment_method,
    lower({{ clean_text('payment_status') }}) as payment_status,
    cast(amount as numeric(12,2)) as amount,
    upper({{ clean_text('currency') }}) as currency,
    {{ clean_text('provider_txn_ref') }} as provider_txn_ref,
    cast(attempt_number as integer) as attempt_number,
    cast(created_at as timestamp) as created_at,
    cast(updated_at as timestamp) as updated_at
from ranked
where _rn = 1
