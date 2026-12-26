-- One row per (sku, price_date): the last observation of the day wins.
--
-- price_date is the observation calendar day (yyyy-mm-dd); when several observations
-- landed on the same SKU/day (e.g. an intra-day re-run), the latest observed_at is kept.
with ranked as (
    select
        sku,
        observed_date                                            as price_date,
        price_idr,
        availability,
        is_promo,
        observed_at,
        row_number() over (
            partition by sku, observed_date order by observed_at desc
        )                                                        as rn
    from {{ ref('apple_stg_prices') }}
)

select
    sku,
    price_date,
    price_idr,
    availability,
    is_promo
from ranked
where rn = 1
