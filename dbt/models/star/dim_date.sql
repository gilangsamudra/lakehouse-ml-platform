-- dim_date: one row per calendar day, covering the posting window with padding.
--
-- Range: min(posted_at) - 30 days .. max(posted_at) + 365 days (both inclusive), built with
-- Trino's sequence()/unnest, so no dbt package is required.
--
--   date_key     yyyymmdd integer (the fact foreign key)
--   date_day     the calendar date
--   day_of_week  ISO 1 (Monday) .. 7 (Sunday)
--   is_weekend   true for Saturday/Sunday
with bounds as (
    select
        date_add('day', -30, min(cast(posted_at as date)))  as start_day,
        date_add('day', 365,  max(cast(posted_at as date))) as end_day
    from {{ ref('stg_job_postings') }}
    where posted_at is not null and posted_at <> ''
),

days as (
    select date_add('day', n, b.start_day) as date_day
    from bounds b
    cross join unnest(sequence(0, date_diff('day', b.start_day, b.end_day), 1)) as t(n)
)

select
    cast(date_format(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    year(date_day)                                   as year,
    quarter(date_day)                                as quarter,
    month(date_day)                                  as month,
    date_format(date_day, '%M')                      as month_name,
    day_of_week(date_day)                            as day_of_week,
    date_format(date_day, '%W')                      as day_name,
    day_of_week(date_day) in (6, 7)                  as is_weekend
from days
