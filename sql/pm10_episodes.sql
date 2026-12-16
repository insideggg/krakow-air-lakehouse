-- PM10 episodes: runs of 3 or more consecutive hours above 50 µg/m³, per sensor.
-- B01: gaps and islands on a condition. Number every hour, number the hours above the
-- threshold; within one unbroken run the difference between the two stays constant.
-- A null value or a missing row ends the run (the hour is not known to be above)

-- we only care about PM10 sensors, and evaluate which hours are above threshold
with hours as (
    select
        f.sensor_id,
        f.measured_at_utc,
        f.value,
        f.value > 50 as above
    from air_gold.fct_measurement_hourly as f
    inner join air_gold.dim_sensor as s on f.sensor_id = s.sensor_id
    where s.pollutant_code = 'PM10'
),
-- gaps and island pattern, in order to avoid incorrect merge of hours which are separated by empty row
-- e.g. 10:00 value: 54; 11:00 - no records; 12:00 - value: 56 -> 10:00 - 12:00 -> 2 hour streak (incorrect)
numbered as (
    select
        *,
        -- count from the static point in time lead to:
        -- consecutive hours belongs to the same island (the same difference)
        -- because hour increases by 1 with every row and row_number increases by 1
        cast(date_diff('hour', timestamp '2000-01-01 00:00:00+00', measured_at_utc) as bigint)
        - row_number() over (
            partition by sensor_id
            order by measured_at_utc
        ) as island
    from hours
    where above
)

select
    sensor_id,
    min(measured_at_utc) as first_hour,
    max(measured_at_utc) as last_hour,
    count(*) as hours,
    max(value) as peak_ug_m3
from numbered
group by sensor_id, island
having count(*) >= 3
order by sensor_id, first_hour
-- BigQuery: timestamp_diff(measured_at_utc, timestamp '2000-01-01 00:00:00+00', hour)
