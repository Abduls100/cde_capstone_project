-- Commission contract in force on the order date (latest effective_from wins).
with ranked as (
    select
        o.order_id,
        c.contract_id,
        c.commission_pct,
        row_number() over (partition by o.order_id order by c.effective_from desc) as _rn
    from {{ ref('stg_orders') }} o
    join {{ ref('stg_restaurant_commission_contracts') }} c
      on c.restaurant_id = o.restaurant_id
     and cast(o.placed_at as date) >= c.effective_from
     and (c.effective_to is null or cast(o.placed_at as date) <= c.effective_to)
)
select order_id, contract_id, commission_pct from ranked where _rn = 1
