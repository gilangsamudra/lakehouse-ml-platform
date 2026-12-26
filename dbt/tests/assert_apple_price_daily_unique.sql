-- Composite grain guard: one row per (sku, price_date). Any duplicate is a model bug.
select sku, price_date, count(*) as n
from {{ ref('apple_price_daily') }}
group by sku, price_date
having count(*) > 1
