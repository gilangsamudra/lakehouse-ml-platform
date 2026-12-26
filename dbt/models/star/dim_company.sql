-- dim_company: current slice of the SCD2 history plus one labelled unknown member.
--
-- Current rows come from the dim_company_snapshot snapshot (dbt_valid_to is null). The
-- unknown member carries the bucket 'unknown' so facts whose company_bucket was never
-- parsed still resolve a key. It is explicitly flagged is_unknown = true.
--
-- company_key = md5 hash of the natural key (company_bucket), per the star key strategy.
with current as (
    select
        company_bucket,
        company_name,
        first_seen,
        last_seen,
        posting_count,
        cast(dbt_valid_from as timestamp(6)) as valid_from_raw,
        cast(dbt_valid_to   as timestamp(6)) as valid_to_raw,
        dbt_valid_to is null                 as is_current
    from {{ ref('dim_company_snapshot') }}
    where dbt_valid_to is null
),

unknown_member as (
    select
        cast('unknown' as varchar) as company_bucket,
        cast('unknown' as varchar) as company_name,
        cast(null as date)         as first_seen,
        cast(null as date)         as last_seen,
        cast(0 as bigint)          as posting_count,
        cast(null as timestamp(6)) as valid_from_raw,
        cast(null as timestamp(6)) as valid_to_raw,
        cast(true as boolean)      as is_current
),

all_rows as (
    select * from current
    union all
    select * from unknown_member
)

select
    lower(to_hex(md5(to_utf8(coalesce(company_bucket, 'unknown'))))) as company_key,
    company_bucket,
    company_name,
    first_seen,
    last_seen,
    posting_count,
    valid_from_raw                                  as valid_from,
    valid_to_raw                                    as valid_to,
    is_current,
    company_bucket = 'unknown'                       as is_unknown
from all_rows
