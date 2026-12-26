-- Clean daily price series, one row per (commodity, price_date), with 7-/30-observation
-- moving averages and a 7-observation price change. ROWS frames keep the windows deterministic
-- on the daily grain. Prices are reported only on PIHPS trading days (weekends are absent),
-- so `d7`/`d30`/`pct_change_7d` are observation windows, not calendar windows, and on day one
-- (<= 6 observations) they are all NULL - that is the honest state, never interpolated.
with daily as (
    select
        cast(commodity        as varchar) as commodity,
        cast(price_date       as varchar) as price_date,
        cast(price_idr_per_kg as double)  as price_idr_per_kg
    from {{ source('lake_silver', 'food_prices_daily') }}
),

windowed as (
    select
        commodity,
        price_date,
        price_idr_per_kg,
        avg(price_idr_per_kg) over (partition by commodity order by price_date
                                    rows between 6 preceding and current row)  as d7,
        avg(price_idr_per_kg) over (partition by commodity order by price_date
                                    rows between 29 preceding and current row) as d30,
        lag(price_idr_per_kg, 7) over (partition by commodity order by price_date) as price_7ago
    from daily
)

select
    commodity,
    price_date,
    price_idr_per_kg,
    round(cast(d7  as double), 2) as d7,
    round(cast(d30 as double), 2) as d30,
    case
        when price_7ago is null or price_7ago = 0 then null
        else round(100.0 * (price_idr_per_kg - price_7ago) / price_7ago, 4)
    end as pct_change_7d
from windowed
