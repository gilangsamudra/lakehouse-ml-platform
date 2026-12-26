-- salary_mid, when present, must never be negative (a parse/contract error if it is).
-- Default severity: this is a correctness assertion, so it fails the build.
select *
from {{ ref('training_set') }}
where salary_mid is not null
  and salary_mid < 0
