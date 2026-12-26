-- Composite grain guard: one row per (month, tech). Any duplicate is a model bug.
select month, tech, count(*) as n
from {{ ref('tech_mention_share_monthly') }}
group by month, tech
having count(*) > 1
