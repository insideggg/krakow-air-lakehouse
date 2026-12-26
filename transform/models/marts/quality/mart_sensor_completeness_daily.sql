-- Grain: one row per sensor per reporting day, from the sensor's first day in the fact to the
-- newest day in the fact. A day with NO rows for a sensor is here too, at 0 hours: a
-- missing day must show as a hole, not vanish from the table.
--
-- Reporting day: the UTC date of measured_at_utc, as in mart_pm10_daily.
-- "Now" never appears: the range ends at the newest day IN THE DATA, so rebuilding from the
-- same landing gives the same table on any day (the backfill checks exactly this)

with hourly as (

    select
        sensor_id,
        cast(measured_at_utc as date) as report_date,
        count(*) as hours_present,
        count(value) as hours_with_value
    from {{ ref('fct_measurement_hourly') }}
    group by sensor_id, cast(measured_at_utc as date)

),

bounds as (

    select sensor_id, min(report_date) as first_day
    from hourly
    group by sensor_id

),

-- range ends at the `newest` day in data, not current_date
newest as (

    select max(report_date) as last_day from hourly

),

sensor_days as (

    select b.sensor_id, d.date_day as report_date
    from bounds as b
    cross join newest as n
    inner join {{ ref('dim_date') }} as d
        on d.date_day between b.first_day and n.last_day

),

quarantined as (

    select
        sensor_id,
        cast(measured_at_utc as date) as report_date,
        count(distinct measured_at_utc) as hours_quarantined
    from {{ ref('mart_measurement_quarantine') }}
    group by sensor_id, cast(measured_at_utc as date)

)

select
    sd.sensor_id,
    s.sensor_code,
    s.pollutant_code,
    sd.report_date,
    24 as hours_expected,
    coalesce(h.hours_present, 0) as hours_present,
    coalesce(h.hours_with_value, 0) as hours_with_value,
    coalesce(q.hours_quarantined, 0) as hours_quarantined,
    round(coalesce(h.hours_with_value, 0) / 24.0, 3) as completeness,
    coalesce(h.hours_with_value, 0) >= {{ var('valid_day_min_hours') }} as meets_daily_rule
from sensor_days as sd
inner join {{ ref('dim_sensor') }} as s on s.sensor_id = sd.sensor_id
left join hourly as h on h.sensor_id = sd.sensor_id and h.report_date = sd.report_date
left join quarantined as q on q.sensor_id = sd.sensor_id and q.report_date = sd.report_date
