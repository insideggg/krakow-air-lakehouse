-- Hourly completeness: every sensor has all of its newest 48 hours in the fact.
--
-- Rows, not values: GIOS publishes a missing reading as a row with a null value (probe
-- Q2), so a missing ROW means the pipeline lost something. A warning, not an error: a
-- sensor that stops publishing is real-world news, not a reason to fail the build.
-- Phase 4 turns this into an alert
{{ config(severity='warn') }}

with newest as (

    select sensor_id, max(measured_at_utc) as newest_hour
    from {{ ref('fct_measurement_hourly') }}
    group by sensor_id

),

present as (

    select f.sensor_id, count(*) as hours_present
    from {{ ref('fct_measurement_hourly') }} as f
    inner join newest as n on n.sensor_id = f.sensor_id
    where {{ dbt.datediff('f.measured_at_utc', 'n.newest_hour', 'hour') }} < 48
    group by f.sensor_id

)

select n.sensor_id, coalesce(p.hours_present, 0) as hours_present, 48 as hours_expected
from newest as n
left join present as p on p.sensor_id = n.sensor_id
where coalesce(p.hours_present, 0) < 48
