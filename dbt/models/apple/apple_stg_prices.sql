{{ config(materialized='view') }}

-- Typed projection of apple_price_observations joined to the apple_skus dimension.
--
-- silver is written by scripts/apple_conform.py with already-declared types; casting here
-- is a contract guard (upstream type drift surfaces at this boundary) and gives the marts
-- a single, documented input shape. Materialised as a view: no data is copied.
with obs as (
    select * from {{ source('lake_silver', 'apple_price_observations') }}
),
skus as (
    select * from {{ source('lake_silver', 'apple_skus') }}
)

select
    cast(o.observed_at      as varchar)  as observed_at,
    cast(o.observed_date    as varchar)  as observed_date,
    cast(o.sku              as varchar)  as sku,
    cast(o.price_idr        as bigint)   as price_idr,
    cast(o.availability     as varchar)  as availability,
    cast(o.is_promo         as boolean)  as is_promo,
    cast(o.source           as varchar)  as source,
    cast(s.family_slug      as varchar)  as family_slug,
    cast(s.product_line     as varchar)  as product_line,
    cast(s.chip             as varchar)  as chip,
    cast(s.cpu_cores        as integer)  as cpu_cores,
    cast(s.gpu_cores        as integer)  as gpu_cores,
    cast(s.ram_gb           as integer)  as ram_gb,
    cast(s.ssd_gb           as integer)  as ssd_gb,
    cast(s.color            as varchar)  as color,
    cast(s.connectivity     as varchar)  as connectivity,
    cast(s.launch_price_idr as bigint)   as launch_price_idr
from obs o
left join skus s on s.sku = o.sku
