-- Grain: one row per calendar day from var('calendar_start') to var('calendar_end')
--
-- Build from four cross joined digit list (0-9999) instead of a recursive CTE: BigQuery
-- stops recursion after 500 iterations, and three years is ~1,100 days. dbt.dateadd and
-- dbt.datediff compile to each engine's own date functions

with digits as (

    select 0 as d union all select 1 union all select 2 union all select 3
    union all select 4 union all select 5 union all select 6 union all select 7
    union all select 8 union all select 9

),

numbers as (

    select ones.d + 10 * tens.d + 100 * hundreds.d + 1000 * thousands.d as n
    from digits as ones
    cross join digits as tens
    cross join digits as hundreds
    cross join digits as thousands

),

days as (

    select
        cast(
            {{ dbt.dateadd('day', 'n', "cast('" ~ var('calendar_start') ~ "' as date)") }}
            as date
        ) as date_day
    from numbers

)

select
    date_day,
    extract(year from date_day) as year,
    extract(month from date_day) as mouth,
    -- ISO weekday (Monday = 1) without engine-specific functions: 2024-01-01 was a Monday
    -- modulo_7 -> Monday yields 0, Saturday = 6 -> +1 -> conventional ISO weekday
    mod({{ dbt.datediff("cast('2024-01-01' as date)", 'date_day', 'day') }}, 7) + 1
        as iso_weekday,
    -- Polish heating season, when PM10 is worst: October to April
    extract(month from date_day) in (10, 11, 12, 1, 2, 3, 4) as is_heating_season
from days
where date_day <= cast('{{ var("calendar_end") }}' as date)
