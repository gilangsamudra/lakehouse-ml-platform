-- fct_postings: one row per posting (292 expected).
--
-- Every dimension key is the md5 hash of coalesce(bucket, 'unknown'), so a fact always
-- resolves a dimension member and the key is never NULL:
--   company_bucket  NULL -> 'unknown' (113 postings are unparsed; they land on the
--                   unknown member of dim_company, not on a fabricated company)
--   role_bucket     NULL -> 'unknown'
--   location_bucket NULL -> 'unknown'
--   remote          NULL -> 'unknown'; true/false hash to the two real dim_remote members
with postings as (
    select
        posting_id,
        cast(date_format(cast(posted_at as date), '%Y%m%d') as integer) as date_key,
        coalesce(company_bucket,  'unknown')                            as company_bucket,
        coalesce(role_bucket,     'unknown')                            as role_bucket,
        coalesce(location_bucket, 'unknown')                            as location_bucket,
        cast(remote as varchar)                                         as remote_value,
        salary_min,
        salary_max,
        salary_mid,
        posted_at,
        source_story_id,
        _run_id                                                         as run_id
    from {{ ref('stg_job_postings') }}
)

select
    posting_id,
    date_key,
    lower(to_hex(md5(to_utf8(company_bucket))))                      as company_key,
    lower(to_hex(md5(to_utf8(role_bucket))))                         as role_key,
    lower(to_hex(md5(to_utf8(location_bucket))))                     as location_key,
    lower(to_hex(md5(to_utf8(coalesce(remote_value, 'unknown')))))   as remote_key,
    salary_min,
    salary_max,
    salary_mid,
    salary_mid is not null                                           as is_salary_disclosed,
    posted_at,
    source_story_id,
    run_id
from postings
