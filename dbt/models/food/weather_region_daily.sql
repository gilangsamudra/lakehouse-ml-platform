-- Weather per (region, weather_date) with a trailing 30-day precipitation sum, a count of dry
-- days (< 1 mm) in that window, and a precipitation anomaly vs the same calendar window in
-- prior years (the Open-Meteo history accumulated by the ingest).
--
-- precip_anomaly_pct = (precip_30d_sum - baseline) / baseline * 100, where baseline is the mean
-- precip_30d_sum over the same month/day in every OTHER year in the dataset. This is the
-- "trailing same-window mean" the SPEC asks for, computed from ~3 years of archive (not from
-- a synthetic backfill). It is NULL when the baseline has no history or is zero.
with daily as (
    select
        cast(region       as varchar) as region,
        cast(weather_date as varchar) as weather_date,
        cast(precip_mm    as double)  as precip_mm,
        cast(tmax_c       as double)  as tmax_c,
        cast(tmin_c       as double)  as tmin_c
    from {{ source('lake_silver', 'weather_daily') }}
),

rolling as (
    select
        region,
        weather_date,
        precip_mm,
        tmax_c,
        tmin_c,
        sum(precip_mm) over (partition by region order by weather_date
                             rows between 29 preceding and current row) as precip_30d_sum,
        sum(case when precip_mm < 1 then 1 else 0 end) over (
            partition by region order by weather_date
            rows between 29 preceding and current row) as dry_days_30,
        year(cast(weather_date as date))  as yr,
        month(cast(weather_date as date)) as mo,
        day(cast(weather_date as date))   as dy
    from daily
),

baseline as (
    select
        a.region,
        a.weather_date,
        avg(b.precip_30d_sum) as base_30d
    from rolling a
    join rolling b
        on b.region = a.region
       and b.mo = a.mo
       and b.dy = a.dy
       and b.yr <> a.yr
    group by a.region, a.weather_date
)

select
    r.region,
    r.weather_date,
    r.precip_mm,
    r.tmax_c,
    r.tmin_c,
    round(cast(r.precip_30d_sum as double), 2) as precip_30d_sum,
    case
        when b.base_30d is null or b.base_30d = 0 then null
        else round((r.precip_30d_sum - b.base_30d) / b.base_30d * 100, 2)
    end as precip_anomaly_pct,
    r.dry_days_30
from rolling r
left join baseline b
    on b.region = r.region
   and b.weather_date = r.weather_date
