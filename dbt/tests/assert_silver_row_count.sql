-- Volume floor: silver must still hold at least 200 postings. Warn-only so a small
-- ingest run raises a signal without blocking the gold rebuild.
{{ config(severity='warn') }}
select count(*) as silver_rows
from {{ source('lake_silver', 'job_postings') }}
having count(*) < 200
