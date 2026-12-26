-- Composite grain guard: one row per (tech, download_date). Any duplicate is a model bug.
select tech, download_date, count(*) as n
from {{ ref('tech_downloads_daily') }}
group by tech, download_date
having count(*) > 1
