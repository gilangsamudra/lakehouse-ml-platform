-- Acceptance: fct_salary_disclosure must hold exactly the 44 salary-disclosed postings.
select count(*) as salary_rows
from {{ ref('fct_salary_disclosure') }}
having count(*) <> 44
