-- Late-delivery diagnostics: placed_date x city x cuisine x hour.
select
    placed_date, city, cuisine_type, placed_hour,
    count(*) as orders,
    sum(case when is_delivered then 1 else 0 end) as delivered_orders,
    sum(case when order_status = '{{ var("cancelled_status") }}' then 1 else 0 end) as cancelled_orders,
    sum(case when is_late then 1 else 0 end) as late_orders,
    sum(case when delay_cause = 'restaurant_prep' then 1 else 0 end) as late_restaurant_prep,
    sum(case when delay_cause = 'courier_transit' then 1 else 0 end) as late_courier_transit,
    sum(case when delay_cause = 'other' then 1 else 0 end) as late_other,
    cast(sum(case when is_late then 1 else 0 end) * 1.0 / nullif(sum(case when is_delivered then 1 else 0 end), 0) as numeric(8,4)) as late_rate,
    avg(total_minutes) as avg_total_minutes,
    avg(prep_minutes) as avg_prep_minutes,
    avg(transit_minutes) as avg_transit_minutes
from {{ ref('fct_orders') }}
group by placed_date, city, cuisine_type, placed_hour
