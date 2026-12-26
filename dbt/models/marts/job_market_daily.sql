-- One row per posting day. Same columns and semantics as the Python-built gold table
-- (scripts/features.py before Phase 2):
--
--   posting_day            yyyy-mm-dd from silver.posted_at ("unknown" when blank)
--   postings               row count for the day
--   postings_with_salary   rows with a parsed salary_mid
--   remote_share           remote rows / all rows, rounded to 4 dp
--   top_locations          map(varchar,bigint) of the 10 most common location buckets
--   role_mix               map(varchar,bigint) of the 10 most common role buckets
--   as_of                  run date (yyyy-mm-dd), overridable with --vars '{as_of: ...}'
--
-- Top-10 is done in two CTEs (row_number rank, then map_agg over rn <= 10) so the map is a
-- real top-10 rather than an approximation. The existing data has <= 10 distinct buckets per
-- day, so no tie ever crosses the cut; ordering by (count desc, key) is deterministic anyway.
{% set as_of = var('as_of', run_started_at.strftime('%Y-%m-%d')) %}

with postings as (
    select
        coalesce(nullif(posted_at, ''), 'unknown')                    as posting_day,
        location_bucket,
        role_bucket,
        salary_mid,
        remote
    from {{ ref('stg_job_postings') }}
),

day_stats as (
    select
        posting_day,
        count(*)                                                      as postings,
        count(salary_mid)                                             as postings_with_salary,
        round(cast(count_if(remote) as double) / cast(count(*) as double), 4) as remote_share
    from postings
    group by posting_day
),

location_counts as (
    select
        posting_day,
        coalesce(nullif(location_bucket, ''), 'unknown')              as location_key,
        count(*)                                                      as n
    from postings
    group by 1, 2
),

location_ranked as (
    select
        posting_day,
        location_key,
        n,
        row_number() over (partition by posting_day order by n desc, location_key) as rn
    from location_counts
),

top_locations as (
    select posting_day, map_agg(location_key, n) as top_locations
    from location_ranked
    where rn <= 10
    group by posting_day
),

role_counts as (
    select
        posting_day,
        coalesce(nullif(role_bucket, ''), 'other')                    as role_key,
        count(*)                                                      as n
    from postings
    group by 1, 2
),

role_ranked as (
    select
        posting_day,
        role_key,
        n,
        row_number() over (partition by posting_day order by n desc, role_key) as rn
    from role_counts
),

top_roles as (
    select posting_day, map_agg(role_key, n) as role_mix
    from role_ranked
    where rn <= 10
    group by posting_day
)

select
    d.posting_day,
    d.postings,
    d.postings_with_salary,
    d.remote_share,
    l.top_locations,
    r.role_mix,
    cast('{{ as_of }}' as varchar) as as_of
from day_stats d
left join top_locations l on l.posting_day = d.posting_day
left join top_roles r     on r.posting_day = d.posting_day
