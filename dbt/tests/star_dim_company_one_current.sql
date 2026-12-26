-- SCD2 integrity: no company_key may have more than one current version. The unknown
-- member counts too, so this catches both duplicate history and a duplicated unknown row.
select
    company_key,
    count(*) as current_versions
from {{ ref('dim_company') }}
where is_current
group by company_key
having count(*) > 1
