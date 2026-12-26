-- dim_role: one row per parsed role_bucket (the 13 categories) plus a labelled unknown.
--
-- Trino 484 has no initcap() function, so the label is built by capitalising each
-- whitespace/hyphen separated token - the closest equivalent behaviour.
with buckets as (
    select distinct role_bucket
    from {{ ref('stg_job_postings') }}
    where role_bucket is not null and role_bucket <> ''
),

with_unknown as (
    select role_bucket from buckets
    union all
    select cast('unknown' as varchar)
)

select
    lower(to_hex(md5(to_utf8(coalesce(role_bucket, 'unknown'))))) as role_key,
    role_bucket,
    array_join(
        transform(
            split(replace(role_bucket, '-', ' '), ' '),
            w -> upper(substr(w, 1, 1)) || substr(w, 2)
        ),
        ' '
    )                                                            as role_label,
    role_bucket = 'unknown'                                      as is_unknown
from with_unknown
