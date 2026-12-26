-- downloads must be >= 0 (a failed fetch is a recorded failure, never a negative count).
select *
from {{ ref('tech_downloads_daily') }}
where downloads < 0
