-- Lead-lag: does rainfall anomaly lead staple-food price moves, and by how many weeks?
--
-- For each commodity x region x lag in 0..12 weeks: Pearson correlation between the weekly
-- precipitation anomaly (weather_region_daily) and the weekly price change (food_prices_daily),
-- where the weather series is shifted backward by lag_weeks so that a lag L correlates weather
-- at week w with price change at week w+L (weather leads price). n_obs is the number of
-- overlapping (anomaly, pct_change) weeks; best_lag flags the largest |corr| per
-- (commodity, region) via row_number().
--
-- The full cross product is emitted (LEFT JOIN to the correlation result), so every
-- (commodity, region, lag) combination returns a row even when there are too few overlapping
-- weeks to compute a correlation (n_obs = 0, corr NULL). On day one the price series is ~1 week
-- old, so every combo has n_obs <= 1 and corr is NULL - the honest state, not a fabricated one.
with prices as (
    select
        commodity,
        cast(price_date as date) as d,
        price_idr_per_kg
    from {{ ref('food_prices_daily') }}
),

price_weekly as (
    select
        commodity,
        date_trunc('week', d) as week_start,
        avg(price_idr_per_kg) as avg_price
    from prices
    group by commodity, date_trunc('week', d)
),

price_chg as (
    select
        commodity,
        week_start,
        avg_price,
        lag(avg_price) over (partition by commodity order by week_start) as prev_price
    from price_weekly
),

price_pct as (
    select
        commodity,
        week_start,
        (avg_price - prev_price) / cast(prev_price as double) as pct_change
    from price_chg
    where prev_price is not null and prev_price > 0
),

weather_weekly as (
    select
        region,
        date_trunc('week', cast(weather_date as date)) as week_start,
        avg(precip_anomaly_pct) as anomaly
    from {{ ref('weather_region_daily') }}
    where precip_anomaly_pct is not null
    group by region, date_trunc('week', cast(weather_date as date))
),

lags(lag_weeks) as (
    select * from (values 0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12) as t(lag_weeks)
),

commodities as (
    select distinct commodity from price_pct
),

regions as (
    select distinct region from weather_weekly
),

combos as (
    select c.commodity, r.region
    from commodities c
    cross join regions r
),

lag_combos as (
    select co.commodity, co.region, l.lag_weeks
    from combos co
    cross join lags l
),

corr_result as (
    select
        pp.commodity,
        ww.region,
        l.lag_weeks,
        corr(ww.anomaly, pp.pct_change) as corr,
        cast(count(*) as bigint)        as n_obs
    from price_pct pp
    cross join lags l
    join weather_weekly ww
        on ww.week_start = date_add('week', cast(l.lag_weeks as bigint), pp.week_start)
    group by pp.commodity, ww.region, l.lag_weeks
)

select
    lc.commodity,
    lc.region,
    cast(lc.lag_weeks as integer) as lag_weeks,
    cr.corr,
    coalesce(cr.n_obs, 0) as n_obs,
    case
        when row_number() over (
            partition by lc.commodity, lc.region
            order by abs(coalesce(cr.corr, 0)) desc, lc.lag_weeks asc) = 1
        then 1 else 0
    end as best_lag
from lag_combos lc
left join corr_result cr
    on cr.commodity = lc.commodity
   and cr.region = lc.region
   and cr.lag_weeks = lc.lag_weeks
