-- Acceptance: fct_postings must hold exactly one row per silver posting (292).
select count(*) as posting_rows
from {{ ref('fct_postings') }}
having count(*) <> 292
