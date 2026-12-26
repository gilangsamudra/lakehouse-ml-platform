-- Typed projection of lake.silver.job_postings.
--
-- silver is written by scripts/conform.py with already-declared types; casting here is a
-- contract guard (an upstream type drift surfaces at this boundary instead of silently
-- propagating into the marts) and gives the marts a single, documented input shape.
-- Materialised as a view: no data is copied, only the projection is registered.
with source as (
    select * from {{ source('lake_silver', 'job_postings') }}
)

select
    cast(posting_id       as varchar) as posting_id,
    cast(company          as varchar) as company,
    cast(role_title       as varchar) as role_title,
    cast(location         as varchar) as location,
    cast(remote           as boolean) as remote,
    cast(salary_text      as varchar) as salary_text,
    cast(salary_min       as double)  as salary_min,
    cast(salary_max       as double)  as salary_max,
    cast(salary_mid       as double)  as salary_mid,
    cast(currency         as varchar) as currency,
    cast(posted_at        as varchar) as posted_at,
    cast(source_story_id  as varchar) as source_story_id,
    cast(company_bucket   as varchar) as company_bucket,
    cast(role_bucket      as varchar) as role_bucket,
    cast(location_bucket  as varchar) as location_bucket,
    cast(is_reply         as boolean) as is_reply,
    cast(_hash            as varchar) as _hash,
    cast(_run_id          as varchar) as _run_id,
    cast(_conformed_at    as varchar) as _conformed_at
from source
