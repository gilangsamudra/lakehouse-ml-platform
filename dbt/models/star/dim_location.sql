-- dim_location: one row per parsed location_bucket plus a labelled unknown member.
with buckets as (
    select distinct location_bucket
    from {{ ref('stg_job_postings') }}
    where location_bucket is not null and location_bucket <> ''
),

with_unknown as (
    select location_bucket from buckets
    union all
    select cast('unknown' as varchar)
)

select
    lower(to_hex(md5(to_utf8(coalesce(location_bucket, 'unknown'))))) as location_key,
    location_bucket,
    location_bucket = 'unknown'                                       as is_unknown
from with_unknown
