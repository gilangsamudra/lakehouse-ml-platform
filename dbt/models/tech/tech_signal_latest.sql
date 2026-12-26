-- One row per tech: latest downloads, 28-day growth %, latest mention share, best lag and its
-- correlation, and a `signal` label.
--
-- The best lag is the lag 0..6 with the largest |corr| among lags that have n_obs >= 12
-- (enough overlap to be meaningful). Signal threshold: |corr| >= 0.30.
--   adoption_ahead_of_hiring   best lag > 0  -> downloads at m correlate with mentions at m+lag
--   hiring_ahead_of_adoption   best lag = 0  -> the hiring signal does not trail adoption
--   no_signal                  |corr| < 0.30 or no valid lag
with dl as (
    select tech, download_date, downloads
    from {{ ref('tech_downloads_daily') }}
),

ranked_dl as (
    select
        tech,
        download_date,
        downloads,
        lag(downloads, 28) over (partition by tech order by download_date) as downloads_28ago,
        row_number() over (partition by tech order by download_date desc) as rn
    from dl
),

latest_dl as (
    select tech, downloads, downloads_28ago
    from ranked_dl
    where rn = 1
),

ranked_mention as (
    select
        tech,
        mention_share,
        row_number() over (partition by tech order by month desc) as rn
    from {{ ref('tech_mention_share_monthly') }}
),

latest_mention as (
    select tech, mention_share
    from ranked_mention
    where rn = 1
),

ranked_lag as (
    select
        tech,
        lag_months,
        corr,
        row_number() over (partition by tech order by abs(corr) desc, lag_months asc) as rn
    from {{ ref('tech_lead_lag') }}
    where n_obs >= 12 and corr = corr          -- corr = corr excludes NaN
),

best_lag as (
    select tech, lag_months, corr
    from ranked_lag
    where rn = 1
)

select
    l.tech,
    l.downloads as latest_downloads,
    case
        when l.downloads_28ago is null or l.downloads_28ago = 0 then null
        else round(100.0 * (l.downloads - l.downloads_28ago) / l.downloads_28ago, 4)
    end as growth_28d_pct,
    lm.mention_share as latest_mention_share,
    bl.lag_months as best_lag_months,
    round(cast(bl.corr as double), 4) as best_corr,
    case
        when bl.corr is null then 'no_signal'
        when abs(bl.corr) < 0.30 then 'no_signal'
        when bl.lag_months > 0 then 'adoption_ahead_of_hiring'
        else 'hiring_ahead_of_adoption'
    end as signal
from latest_dl l
left join latest_mention lm on lm.tech = l.tech
left join best_lag bl on bl.tech = l.tech
