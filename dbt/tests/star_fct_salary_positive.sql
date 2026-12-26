-- Salary fact sanity: a disclosed salary midpoint must be strictly positive.
select
    posting_id,
    salary_mid
from {{ ref('fct_salary_disclosure') }}
where salary_mid <= 0
