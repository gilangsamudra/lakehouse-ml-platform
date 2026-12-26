-- precipitation_sum is a physical amount: never negative.
select *
from {{ ref('weather_region_daily') }}
where precip_mm is null or precip_mm < 0
