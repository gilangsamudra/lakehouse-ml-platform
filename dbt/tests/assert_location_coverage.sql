-- Parse-quality floor: at least 2% of silver postings must carry a parsed location.
-- Warn-only; scripts/parse_eval.py reports the per-pattern detail behind this number.
{{ config(severity='warn') }}
select
    count(*)                                                        as silver_rows,
    count(location)                                                 as with_location,
    cast(count(location) as double) / cast(count(*) as double)      as location_coverage
from {{ source('lake_silver', 'job_postings') }}
having cast(count(location) as double) / cast(count(*) as double) < 0.02
