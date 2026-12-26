-- One row per (tech, download_date): total daily downloads summed across ecosystems
-- (a tech mapped to both PyPI and npm adds the two series), plus the 7- and 28-day moving
-- averages. ROWS frames keep the windows deterministic on the daily grain.
with daily as (
    select
        cast(tech          as varchar) as tech,
        cast(download_date as varchar) as download_date,
        cast(sum(downloads) as bigint) as downloads
    from {{ source('lake_silver', 'tech_downloads_daily') }}
    group by tech, download_date
),

windowed as (
    select
        tech,
        download_date,
        downloads,
        avg(downloads) over (partition by tech order by download_date
                             rows between 6 preceding and current row)  as d7,
        avg(downloads) over (partition by tech order by download_date
                             rows between 27 preceding and current row) as d28
    from daily
)

select
    tech,
    download_date,
    downloads,
    round(cast(d7  as double), 2) as d7,
    round(cast(d28 as double), 2) as d28
from windowed
