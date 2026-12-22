-- Courier cost per order = shift pay (base rate x hours + peak bonus x peak-hour orders) spread evenly over the shift's orders.
-- ASSUMPTION: peak_bonus_per_order applies to orders picked up in peak hours.
with matched as (
    select
        o.order_id,
        s.shift_id,
        s.base_hourly_rate,
        s.peak_bonus_per_order,
        s.shift_start_ts,
        s.shift_end_ts,
        case when cast(extract(hour from o.picked_up_at) as integer) in ({{ var('peak_hours') | join(', ') }}) then 1 else 0 end as is_peak,
        row_number() over (partition by o.order_id order by s.shift_start_ts desc) as _rn
    from {{ ref('stg_orders') }} o
    join {{ ref('stg_courier_shifts_incentives') }} s
      on s.courier_id = o.courier_id
     and o.picked_up_at >= s.shift_start_ts
     and o.picked_up_at <  s.shift_end_ts
    where o.picked_up_at is not null
),

one_shift as (
    select * from matched where _rn = 1
),

per_shift as (
    select
        shift_id,
        max(base_hourly_rate) as base_hourly_rate,
        max(peak_bonus_per_order) as peak_bonus_per_order,
        max({{ dbt.datediff('shift_start_ts', 'shift_end_ts', 'second') }}) / 3600.0 as shift_hours,
        count(*) as shift_orders,
        sum(is_peak) as peak_orders
    from one_shift
    group by shift_id
)

select
    m.order_id,
    m.shift_id,
    p.shift_orders,
    cast((coalesce(p.base_hourly_rate, 0) * p.shift_hours
          + coalesce(p.peak_bonus_per_order, 0) * p.peak_orders) / p.shift_orders as numeric(12,2)) as courier_cost
from one_shift m
join per_shift p on p.shift_id = m.shift_id
