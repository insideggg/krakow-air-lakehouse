-- Every run of missing hours per sensor: gaps and islands
-- A ROW missing from the fact (not a null value: GIOS publishes those as rows) means a
-- gap. Each row looks at the next hour it has; more than one hour apart is a gap
with ordered as (
    select
        sensor_id,
        measured_at_utc,
        lead(measured_at_utc) over (partition by sensor_id order by measured_at_utc) as next_hour
    from air_gold.fct_measurement_hourly
)
select
    sensor_id,
    measured_at_utc + interval 1 hour as first_missing_hour,
    next_hour - interval 1 hour as last_missing_hour,
    cast(date_diff('hour', measured_at_utc, next_hour) - 1 as integer) as missing_hours
from ordered
where next_hour > measured_at_utc + interval 1 hour
order by sensor_id, first_missing_hour
-- BigQuery: timestamp_add(measured_at_utc, interval 1 hour) and
-- timestamp_diff(next_hour, measured_at_utc, hour)
