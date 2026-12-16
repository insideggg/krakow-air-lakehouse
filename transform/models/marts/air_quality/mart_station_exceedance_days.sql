-- Grain: one row per PM10 sensor per calendar year (Kraków runs one hourly PM10 sensor per
-- station, probe Q1, so this is also one row per station per year).
--
-- The EU allows 35 days a year above 50 µg/m³ (PM10 daily mean). Days without a valid
-- mean are counted separately: an exceedance count without its coverage is misleading

with yearly as (

    select
        sensor_id,
        station_code,
        extract(year from report_date) as year,
        count(*) as days_reported,
        sum(case when is_valid_day then 1 else 0 end) as valid_days,
        sum(case when exceeds_daily_limit then 1 else 0 end) as exceedance_days
    from {{ ref('mart_pm10_daily') }}
    group by sensor_id, station_code, extract(year from report_date)

)

select
    y.sensor_id,
    y.station_code,
    st.station_name,
    y.year,
    y.days_reported,
    y.valid_days,
    y.exceedance_days,
    p.eu_daily_limit_max_days_per_year as allowed_days,
    y.exceedance_days > p.eu_daily_limit_max_days_per_year as limit_breached
from yearly as y
inner join {{ ref('dim_station') }} as st
    on st.station_code = y.station_code and st.is_current
cross join (
    select eu_daily_limit_max_days_per_year
    from {{ ref('dim_pollutant') }}
    where pollutant_code = 'PM10'
) as p
