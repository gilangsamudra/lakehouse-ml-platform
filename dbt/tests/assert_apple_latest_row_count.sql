-- gold.apple_price_latest must cover every SKU in silver (one row per SKU).
with latest as (
    select count(*) as n from {{ ref('apple_price_latest') }}
),
skus as (
    select count(distinct sku) as n from {{ source('lake_silver', 'apple_skus') }}
)
select latest.n as latest_rows, skus.n as silver_skus
from latest, skus
where latest.n < skus.n
