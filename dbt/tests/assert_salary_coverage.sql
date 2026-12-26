-- Parse-quality floor: at least 10% of silver postings must carry a parsed salary_mid.
-- Warn-only; scripts/parse_eval.py reports the per-pattern detail behind this number.
{{ config(severity='warn') }}
select
    count(*)                                                        as silver_rows,
    count(salary_mid)                                               as with_salary,
    cast(count(salary_mid) as double) / cast(count(*) as double)    as salary_coverage
from {{ source('lake_silver', 'job_postings') }}
having cast(count(salary_mid) as double) / cast(count(*) as double) < 0.10
