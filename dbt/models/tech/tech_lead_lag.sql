-- Lead-lag: does adoption (downloads) lead hiring demand (mentions), and by how many months?
--
-- For each tech and lag 0..6, Pearson correlation between month-over-month download growth and
-- mention share, where the mention-share series is shifted forward by lag_months: the pair for
-- lag L correlates growth at month m with mention share at month m+L. A positive lag that
-- maximises |corr| means adoption runs ahead of hiring.
--
-- n_obs is the number of overlapping (growth, mention_share) pairs. Lags with few pairs keep
-- rows here (they are filtered downstream in tech_signal_latest at n_obs >= 12).
with daily as (
    select tech, cast(download_date as date) as d, downloads
    from {{ ref('tech_downloads_daily') }}
),

monthly as (
    select
        tech,
        cast(date_trunc('month', d) as date) as month_start,
        sum(downloads) as downloads
    from daily
    group by tech, cast(date_trunc('month', d) as date)
),

with_prev as (
    select
        tech,
        month_start,
        downloads,
        lag(downloads) over (partition by tech order by month_start) as prev_downloads
    from monthly
),

growth as (
    select
        tech,
        month_start,
        (downloads - prev_downloads) / cast(prev_downloads as double) as growth
    from with_prev
    where prev_downloads is not null and prev_downloads > 0
),

mentions as (
    select tech, cast(month || '-01' as date) as month_start, mention_share
    from {{ ref('tech_mention_share_monthly') }}
),

lags(lag_months) as (
    select * from (values 0, 1, 2, 3, 4, 5, 6) as t(lag_months)
),

joined as (
    select
        g.tech,
        l.lag_months,
        g.growth,
        ms.mention_share
    from growth g
    cross join lags l
    left join mentions ms
        on ms.tech = g.tech
       and ms.month_start = date_add('month', cast(l.lag_months as bigint), g.month_start)
    where ms.mention_share is not null
)

select
    tech,
    cast(lag_months as integer) as lag_months,
    corr(growth, mention_share) as corr,
    cast(count(*) as bigint)   as n_obs
from joined
group by tech, lag_months
