-- Composite grain guard: one row per (tech, lag_months). Any duplicate is a model bug.
select tech, lag_months, count(*) as n
from {{ ref('tech_lead_lag') }}
group by tech, lag_months
having count(*) > 1
