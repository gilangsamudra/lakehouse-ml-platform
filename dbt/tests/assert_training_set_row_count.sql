-- Volume floor: the labelled training set must hold at least 40 rows. Warn-only.
{{ config(severity='warn') }}
select count(*) as training_rows
from {{ ref('training_set') }}
having count(*) < 40
