-- One row per SKU: latest price/availability plus launch comparison and per-family rank.
-- price_rank_in_family is 1 for the cheapest current price in the product line.
with skus as (
    select sku, product_line, chip, ram_gb, ssd_gb, color, launch_price_idr
    from {{ source('lake_silver', 'apple_skus') }}
),

obs as (
    select sku, observed_date, price_idr, availability, observed_at
    from {{ ref('apple_stg_prices') }}
),

latest_obs as (
    select sku, price_idr, availability, observed_at
    from (
        select
            sku, price_idr, availability, observed_at,
            row_number() over (partition by sku order by observed_at desc) as rn
        from obs
    ) t
    where rn = 1
),

stats as (
    select
        sku,
        min(price_idr)          as min_price_to_date,
        max(price_idr)          as max_price_to_date,
        count(distinct observed_date) as days_observed
    from obs
    group by sku
),

combined as (
    select
        s.sku,
        s.product_line,
        s.chip,
        s.ram_gb,
        s.ssd_gb,
        s.color,
        l.price_idr,
        l.availability,
        s.launch_price_idr,
        st.min_price_to_date,
        st.max_price_to_date,
        st.days_observed,
        l.observed_at,
        row_number() over (
            partition by s.product_line order by l.price_idr asc, s.sku asc
        ) as price_rank_in_family
    from skus s
    left join latest_obs l on l.sku = s.sku
    left join stats st     on st.sku = s.sku
)

select
    sku,
    product_line,
    chip,
    ram_gb,
    ssd_gb,
    color,
    price_idr,
    availability,
    launch_price_idr,
    round(100.0 * (price_idr - launch_price_idr) / launch_price_idr, 4) as pct_vs_launch,
    min_price_to_date,
    max_price_to_date,
    days_observed,
    price_rank_in_family,
    (price_rank_in_family = 1)                                       as is_cheapest_in_family,
    observed_at                                                      as last_observed_at
from combined
