-- Rolling 24-hour mean of PM10 per sensor, over the hours that have a value.
-- B01: frames. RANGE, not ROWS: "the previous 23 rows" is 23 hours only when no hour is
-- missing. RANGE counts time, so a gap shrinks the window instead of stretching it
select
    f.sensor_id,
    f.measured_at_utc,
    f.value,
    avg(f.value) over (
        partition by f.sensor_id
        order by f.measured_at_utc
        range between interval 23 hours preceding and current row
    ) as mean_24h,
    count(f.value) over (
        partition by f.sensor_id
        order by f.measured_at_utc
        range between interval 23 hours preceding and current row
    ) as value_in_window
from air_gold.fct_measurement_hourly as f
inner join air_gold.dim_sensor as s on s.sensor_id = f.sensor_id
where pollutant_code = 'PM10'
order by f.sensor_id, f.measured_at_utc
-- BigQuery: RANGE needs a numeric key, so order by unix_seconds(measured_at_utc)
-- and `range between 82800 preceding and current row`
