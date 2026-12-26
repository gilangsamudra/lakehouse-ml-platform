-- Typed projection of silver.tech_mentions_monthly: one row per (month, tech), where
-- mention_share = mentions / total_comments for that hiring month. Rows with zero mentions
-- still carry mention_share = 0.0 (a real observation, not a gap).
select
    cast(month          as varchar) as month,
    cast(tech           as varchar) as tech,
    cast(mentions       as integer) as mentions,
    cast(total_comments as integer) as total_comments,
    cast(mention_share  as double)  as mention_share
from {{ source('lake_silver', 'tech_mentions_monthly') }}
