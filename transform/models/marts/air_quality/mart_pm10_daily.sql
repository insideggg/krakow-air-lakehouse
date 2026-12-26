-- Grain: one row per PM10 sensor per reporting day.
--
-- Reporting day = the day on GIOS's archival clock (fixed UTC+01:00), bucketing each hour
-- by its START. Labels mark the hour's end, so the hour labelled 01:00 CET on day D starts
-- at 00:00 CET on D, and the hour labeled 00:00 CET on D+1 starts at 23:00 CET on D.
-- In UTC both labels fall on D (00:00 and 23:00 UTC), so the reporting day is simply the
-- UTC date of measured_at_utc. Verified by test_pm10_day_boundaries.
--
-- A daily mean counts only with at least var('valid_day_min_hours') values (EU 75 % rule)

with pm10_sensors as (

    select sensor_id, station_code
    from {{ ref('dim_sensor') }}
    where pollutant_code = 'PM10'

),

daily as (

    select
        f.sensor_id,
        cast(f.measured_at_utc as date) as report_date,
        count(*) as hours_present,
        count(f.value) as hours_with_value,
        round(avg(f.value), 6) as mean_of_present_values
    from {{ ref('fct_measurement_hourly') }} as f
    inner join pm10_sensors as s on s.sensor_id = f.sensor_id
    group by f.sensor_id, cast(f.measured_at_utc as date)
),

limits as (

    select eu_daily_limit_ug_m3
    from {{ ref('dim_pollutant') }}
    where pollutant_code = 'PM10'

)

select
    d.sensor_id,
    s.station_code,
    st.station_version_key,
    st.station_name,
    d.report_date,
    dd.year,
    dd.is_heating_season,
    d.hours_present,
    d.hours_with_value,
    d.hours_with_value >= {{ var('valid_day_min_hours') }} as is_valid_day,
    case
        when d.hours_with_value >= {{ var('valid_day_min_hours') }}
            then d.mean_of_present_values
    end as daily_mean_ug_m3,
    coalesce(
        d.hours_with_value >= {{ var('valid_day_min_hours') }}
        and d.mean_of_present_values > l.eu_daily_limit_ug_m3,
        false
    ) as exceeds_daily_limit
from daily as d
inner join pm10_sensors as s on s.sensor_id = d.sensor_id
-- As-of join: the station version valid on that day. Inferred members guarantee a match
inner join {{ ref('dim_station') }} as st
    on st.station_code = s.station_code
    and st.valid_from <= d.report_date
    and d.report_date < st.valid_to
left join {{ ref('dim_date') }} as dd on dd.date_day = d.report_date
cross join limits as l
