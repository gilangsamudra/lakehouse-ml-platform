-- Coverage: every posting date in silver must exist in dim_date. dim_date pads the range,
-- so any row here means a posting fell outside the generated calendar.
select p.posting_date
from (
    select distinct cast(posted_at as date) as posting_date
    from {{ ref('stg_job_postings') }}
    where posted_at is not null and posted_at <> ''
) p
left join {{ ref('dim_date') }} d
    on d.date_day = p.posting_date
where d.date_day is null
