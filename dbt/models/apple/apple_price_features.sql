-- Per-SKU daily price features (grain sku, price_date), windowed over the price history
-- ordered by date. Windows use ROWS frames so they are deterministic on a daily grain
-- (one row per SKU per day).
with daily as (
    select sku, price_date, price_idr
    from {{ ref('apple_price_daily') }}
),

windowed as (
    select
        sku,
        price_date,
        price_idr,
        avg(price_idr) over (partition by sku order by price_date
                             rows between 6 preceding and current row)  as ma_7,
        avg(price_idr) over (partition by sku order by price_date
                             rows between 29 preceding and current row) as ma_30,
        lag(price_idr, 1)  over (partition by sku order by price_date)  as prev_1,
        lag(price_idr, 7)  over (partition by sku order by price_date)  as prev_7,
        lag(price_idr, 30) over (partition by sku order by price_date)  as prev_30,
        min(price_idr) over (partition by sku order by price_date
                             rows between 29 preceding and current row)  as rolling_min_30,
        max(price_idr) over (partition by sku order by price_date
                             rows between 29 preceding and current row)  as rolling_max_30,
        stddev_pop(price_idr) over (partition by sku order by price_date
                             rows between 29 preceding and current row)  as std_30
    from daily
),

min_hits as (
    select
        sku,
        price_date,
        price_idr,
        ma_7,
        ma_30,
        prev_1,
        prev_7,
        prev_30,
        rolling_min_30,
        rolling_max_30,
        std_30,
        max(case when price_idr = rolling_min_30 then price_date end)
            over (partition by sku order by price_date
                  rows between 29 preceding and current row) as min_hit_date
    from windowed
)

select
    sku,
    price_date,
    price_idr,
    round(cast(ma_7  as double), 2) as ma_7,
    round(cast(ma_30 as double), 2) as ma_30,
    case when prev_1 is null then null
         else round(100.0 * (price_idr - prev_1) / prev_1, 4) end  as pct_change_1d,
    case when prev_7 is null then null
         else round(100.0 * (price_idr - prev_7) / prev_7, 4) end  as pct_change_7d,
    case when prev_30 is null then null
         else round(100.0 * (price_idr - prev_30) / prev_30, 4) end as pct_change_30d,
    rolling_min_30,
    rolling_max_30,
    case when std_30 is null or std_30 = 0 then null
         else round(cast((price_idr - ma_30) / std_30 as double), 4) end as zscore_30,
    cast(date_diff('day', cast(min_hit_date as date), cast(price_date as date)) as integer)
        as days_since_min
from min_hits
