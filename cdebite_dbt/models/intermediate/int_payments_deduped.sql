-- One row per order: prefer a successful attempt, else the latest attempt.
with ranked as (
    select
        p.*,
        row_number() over (
            partition by order_id
            order by case when payment_status in ({{ sql_list(var('successful_payment_statuses')) }}) then 0 else 1 end,
                     attempt_number desc nulls last, created_at desc nulls last, payment_id
        ) as _rn,
        count(*) over (partition by order_id) as payment_attempts
    from {{ ref('stg_payments') }} p
    where order_id is not null
)

select
    order_id,
    payment_id,
    payment_method,
    payment_status,
    amount as paid_amount,
    currency,
    payment_attempts,
    case when payment_status in ({{ sql_list(var('successful_payment_statuses')) }}) then true else false end as is_paid
from ranked
where _rn = 1
