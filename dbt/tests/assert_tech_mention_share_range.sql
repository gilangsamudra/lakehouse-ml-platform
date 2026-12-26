-- mention_share is a fraction: always between 0 and 1 inclusive.
select *
from {{ ref('tech_mention_share_monthly') }}
where mention_share < 0 or mention_share > 1
