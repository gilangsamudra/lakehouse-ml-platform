-- price_idr must be a positive listed retail price (a contract error if not).
select *
from {{ ref('apple_price_daily') }}
where price_idr is null or price_idr <= 0
