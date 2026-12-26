-- price_idr_per_kg must be a positive price (a contract error if not).
select *
from {{ ref('food_prices_daily') }}
where price_idr_per_kg is null or price_idr_per_kg <= 0
