-- One row per commodity: the strongest (region, lag) from food_weather_leadlag, its direction,
-- the number of weeks of price history, and an honest status.
--
-- A lag is only considered when it has >= 12 overlapping weeks (n_obs >= 12) and a defined
-- correlation (corr = corr excludes NaN). On day one the price series is ~1 week old, so no lag
-- qualifies, strongest_region / best_lag_weeks / corr are NULL, direction is 'insufficient',
-- and status is 'insufficient_history' - exactly the expected first-run state, not faked.
with leadlag as (
    select * from {{ ref('food_weather_leadlag') }}
),

price_weeks as (
    select
        commodity,
        count(distinct date_trunc('week', cast(price_date as date))) as weeks_of_history
    from {{ ref('food_prices_daily') }}
    group by commodity
),

ranked as (
    select
        l.commodity,
        l.region,
        l.lag_weeks,
        l.corr,
        row_number() over (
            partition by l.commodity
            order by abs(l.corr) desc, l.lag_weeks asc) as rn
    from leadlag l
    where l.n_obs >= 12
      and l.corr = l.corr
),

best as (
    select commodity, region, lag_weeks, corr
    from ranked
    where rn = 1
)

select
    p.commodity,
    b.region as strongest_region,
    b.lag_weeks as best_lag_weeks,
    round(cast(b.corr as double), 4) as corr,
    case
        when b.corr is null then 'insufficient'
        when b.corr >= 0    then 'positive'
        else                     'negative'
    end as direction,
    cast(p.weeks_of_history as integer) as weeks_of_history,
    case
        when p.weeks_of_history < 12 then 'insufficient_history'
        else                              'ready'
    end as status
from price_weeks p
left join best b on b.commodity = p.commodity
