select placed_date, city, cuisine_type, placed_hour, count(*) as n
from {{ ref('mart_delivery_performance') }}
group by placed_date, city, cuisine_type, placed_hour
having count(*) > 1
