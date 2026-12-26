-- Composite grain guard: one row per (commodity, region, lag_weeks).
select commodity, region, lag_weeks, count(*) as n
from {{ ref('food_weather_leadlag') }}
group by commodity, region, lag_weeks
having count(*) > 1
