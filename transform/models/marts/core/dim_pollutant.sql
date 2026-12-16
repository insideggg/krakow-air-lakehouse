-- Grain: one row per pollutant code. Reference data from seed, so it is versioned in git
select
    pollutant_code,
    name_en,
    name_pl,
    unit,
    eu_daily_limit_ug_m3,
    eu_daily_limit_max_days_per_year
from {{ ref('pollutants') }}
