with base as (
    select
        o.order_id,
        o.order_status,
        o.placed_at,
        r.city,
        r.cuisine_type,
        r.avg_prep_time_mins as expected_prep_minutes,
        {{ minutes_between('o.placed_at', 'o.preparing_at') }}      as acceptance_minutes,
        {{ minutes_between('o.preparing_at', 'o.picked_up_at') }}   as prep_minutes,
        {{ minutes_between('o.picked_up_at', 'o.delivered_at') }}   as transit_minutes,
        {{ minutes_between('o.placed_at', 'o.delivered_at') }}      as total_minutes,
        cast(extract(hour from o.placed_at) as integer)             as placed_hour
    from {{ ref('stg_orders') }} o
    left join {{ ref('stg_restaurants') }} r on r.restaurant_id = o.restaurant_id
),

flags as (
    select
        *,
        case when placed_hour in ({{ var('peak_hours') | join(', ') }}) then true else false end as is_peak_hour,
        case when total_minutes > {{ var('delivery_sla_minutes') }} then true
             when total_minutes is not null then false end as is_late,
        prep_minutes - expected_prep_minutes as prep_excess_minutes,
        transit_minutes - {{ var('expected_transit_minutes') }} as transit_excess_minutes
    from base
)

select
    *,
    case
        when is_late is not true then null
        when coalesce(prep_excess_minutes, 0) >= {{ var('prep_delay_threshold_minutes') }}
             and coalesce(prep_excess_minutes, 0) >= coalesce(transit_excess_minutes, 0) then 'restaurant_prep'
        when coalesce(transit_excess_minutes, 0) > 0 then 'courier_transit'
        else 'other'
    end as delay_cause
from flags
