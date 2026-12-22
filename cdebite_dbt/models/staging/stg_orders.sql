-- 1:1 with raw.orders: trim/cast/standardise, dedupe on order_id. No joins, no business logic.
with src as (
    select * from {{ source('raw', 'orders') }}
),

ranked as (
    select *, row_number() over (partition by order_id order by updated_at desc nulls last, _loaded_at desc) as _rn
    from src
    where order_id is not null
)

select
    cast({{ clean_text('order_id') }} as varchar(64)) as  order_id,
    cast({{ clean_text('user_id') }} as varchar(64)) as user_id,
    cast({{ clean_text('restaurant_id') }} as varchar(64)) as restaurant_id,
    cast({{ clean_text('courier_id') }} as varchar(64)) as courier_id,
    upper({{ clean_text('promo_code') }}) as promo_code,
    lower({{ clean_text('order_status') }}) as order_status,
    cast(subtotal_amount as numeric(12,2)) as subtotal_amount,
    cast(delivery_fee as numeric(12,2)) as delivery_fee,
    cast(discount_amount as numeric(12,2)) as discount_amount,
    cast(total_amount as numeric(12,2)) as total_amount,
    cast(placed_at as timestamp) as placed_at,
    cast(preparing_at as timestamp) as preparing_at,
    cast(picked_up_at as timestamp) as picked_up_at,
    cast(delivered_at as timestamp) as delivered_at,
    cast(cancelled_at as timestamp) as cancelled_at,
    cast(updated_at as timestamp) as updated_at
from ranked
where _rn = 1
