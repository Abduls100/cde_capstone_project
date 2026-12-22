with orders as (
    select user_id, min(placed_at) as first_order_at, max(placed_at) as last_order_at, count(*) as lifetime_orders
    from {{ ref('stg_orders') }}
    group by user_id
)
select
    u.user_id, u.full_name, u.email, u.email_is_valid, u.phone_number, u.city,
    u.signup_at, u.account_status,
    o.first_order_at, o.last_order_at, coalesce(o.lifetime_orders, 0) as lifetime_orders
from {{ ref('stg_users') }} u
left join orders o on o.user_id = u.user_id
