-- Grain: one row per order. Margin is only computed for delivered orders.
with refunds as (
    select order_id, sum(refund_amount) as refund_amount
    from {{ ref('stg_support_refunds_disputes') }}
    where status in ({{ sql_list(var('approved_refund_statuses')) }})
    group by order_id
),

items as (
    select order_id, count(*) as item_count, sum(line_total) as items_total
    from {{ ref('stg_order_items') }}
    group by order_id
),

joined as (
    select
        o.order_id, o.user_id, o.restaurant_id, o.courier_id, o.promo_code, o.order_status,
        o.subtotal_amount, o.delivery_fee, o.discount_amount, o.total_amount,
        o.placed_at, o.preparing_at, o.picked_up_at, o.delivered_at, o.cancelled_at,
        cast(o.placed_at as date) as placed_date,
        t.placed_hour, t.is_peak_hour, t.city, t.cuisine_type,
        t.acceptance_minutes, t.prep_minutes, t.transit_minutes, t.total_minutes,
        t.is_late, t.delay_cause,
        p.payment_method, p.payment_status, p.payment_attempts, p.is_paid,
        i.item_count, i.items_total,
        k.contract_id, k.commission_pct,
        s.shift_id, s.courier_cost,
        coalesce(r.refund_amount, 0) as refund_amount,
        case when o.order_status = '{{ var("delivered_status") }}' then true else false end as is_delivered
    from {{ ref('stg_orders') }} o
    left join {{ ref('int_order_timings') }}      t on t.order_id = o.order_id
    left join {{ ref('int_payments_deduped') }}   p on p.order_id = o.order_id
    left join {{ ref('int_order_contract') }}     k on k.order_id = o.order_id
    left join {{ ref('int_courier_shift_costs') }} s on s.order_id = o.order_id
    left join refunds r on r.order_id = o.order_id
    left join items   i on i.order_id = o.order_id
),

econ as (
    select
        *,
        cast(subtotal_amount * coalesce(commission_pct, 0) / 100.0 as numeric(12,2)) as commission_amount
    from joined
)

select
    *,
    cast(commission_amount + coalesce(delivery_fee, 0) as numeric(12,2)) as platform_revenue,
    case when is_delivered then
        cast(commission_amount + coalesce(delivery_fee, 0) - coalesce(discount_amount, 0)
             - refund_amount - coalesce(courier_cost, 0) as numeric(12,2))
    end as contribution_margin,
    case when is_delivered then (contract_id is not null and shift_id is not null) end as margin_is_complete,
    contract_id is not null as has_contract,
    shift_id is not null as has_shift,
    abs(coalesce(subtotal_amount,0) + coalesce(delivery_fee,0) - coalesce(discount_amount,0) - coalesce(total_amount,0)) < 0.02 as amount_reconciles,
    abs(coalesce(items_total,0) - coalesce(subtotal_amount,0)) < 0.02 as items_reconcile
from econ
