-- Labelled training rows only (salary_mid parsed), same columns and semantics as the
-- Python-built gold table. Bucket fallbacks mirror scripts/features.py:
--   company_bucket / location_bucket -> 'unknown' when null or blank
--   role_bucket                      -> 'other'   when null or blank
--   remote                           -> false     when null
--
-- as_of  : run date, overridable with --vars '{as_of: ...}'
-- run_id : KESTRA_RUN_ID (or RUN_ID) when set, else 'manual' - identical to common.run_id()
--
-- NOTE: gold.train_reference is intentionally not modelled here. It is the population the
-- model trained on, snapshot at train time by scripts/features.py --reference-only.
{% set as_of = var('as_of', run_started_at.strftime('%Y-%m-%d')) %}
{% set run_id = env_var('KESTRA_RUN_ID', env_var('RUN_ID', 'manual')) %}

select
    cast('{{ as_of }}' as varchar)                                as as_of,
    cast('{{ run_id }}' as varchar)                               as run_id,
    posting_id,
    coalesce(nullif(company_bucket, ''), 'unknown')               as company_bucket,
    coalesce(nullif(role_bucket, ''), 'other')                    as role_bucket,
    coalesce(nullif(location_bucket, ''), 'unknown')              as location_bucket,
    coalesce(remote, false)                                       as remote,
    posted_at,
    salary_mid,
    currency
from {{ ref('stg_job_postings') }}
where salary_mid is not null
