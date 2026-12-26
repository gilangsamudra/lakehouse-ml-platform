-- fct_salary_disclosure: one row per posting with a parsed salary (44 expected).
--
-- A narrow fact over the same posting grain, carrying only the salary measures and the
-- conformed keys. Key resolution matches fct_postings exactly.
with postings as (
    select
        posting_id,
        cast(date_format(cast(posted_at as date), '%Y%m%d') as integer) as date_key,
        coalesce(company_bucket,  'unknown')                            as company_bucket,
        coalesce(role_bucket,     'unknown')                            as role_bucket,
        coalesce(location_bucket, 'unknown')                            as location_bucket,
        salary_mid,
        salary_min,
        salary_max,
        currency
    from {{ ref('stg_job_postings') }}
    where salary_mid is not null
)

select
    posting_id,
    date_key,
    lower(to_hex(md5(to_utf8(company_bucket))))  as company_key,
    lower(to_hex(md5(to_utf8(role_bucket))))     as role_key,
    lower(to_hex(md5(to_utf8(location_bucket)))) as location_key,
    salary_mid,
    salary_min,
    salary_max,
    currency
from postings
