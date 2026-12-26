-- Snapshot input for the dim_company SCD2 history.
--
-- One row per parsed company_bucket (NULL buckets are the unparsed tail; they map to the
-- synthetic unknown member in dim_company, not to a real company). company_name is the
-- minimum parsed company label observed for that bucket; first_seen/last_seen are the
-- posting dates the bucket spans.
select
    company_bucket,
    min(company)                as company_name,
    min(cast(posted_at as date)) as first_seen,
    max(cast(posted_at as date)) as last_seen,
    count(*)                    as posting_count
from {{ ref('stg_job_postings') }}
where company_bucket is not null and company_bucket <> ''
group by company_bucket
