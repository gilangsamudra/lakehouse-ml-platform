-- SCD2 history for dim_company.
--
-- Source: star/company_snapshot_src.sql. Trigger: a change in company_name for a
-- company_bucket starts a new version (strategy = check, check_cols = ['company_name']);
-- first_seen/last_seen/posting_count are carried forward without starting a version.
-- Current rows are those with dbt_valid_to is null; dim_company selects exactly those.
--
-- In the prod target (schema = gold) this table is lake.gold.dim_company_history.
{% snapshot dim_company_snapshot %}

{{ config(
    unique_key='company_bucket',
    strategy='check',
    check_cols=['company_name'],
    alias='dim_company_history'
) }}

select
    company_bucket,
    company_name,
    first_seen,
    last_seen,
    posting_count
from {{ ref('company_snapshot_src') }}

{% endsnapshot %}
