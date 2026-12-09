-- How far back archival history reaches for the worst-covered sensor, after each fetch date.
-- "90 days reached" = the first fetch_date with sensors_missing = 0 and days_back_worst >= 90
with landing as (
    select fetch_date, sensor_id, measured_at_utc
    from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
    where source_endpoint = 'archival'
),
oldest_per_day as (
    select fetch_date, sensor_id, min(measured_at_utc) as oldest
    from landing
    group by fetch_date, sensor_id
),
days as (select distinct fetch_date from landing),
sensors as (select distinct sensor_id from landing),
reach as (
    select d.fetch_date, s.sensor_id, min(o.oldest) as oldest_so_far
    from days as d
    cross join sensors as s
    left join oldest_per_day as o
        on o.sensor_id = s.sensor_id and o.fetch_date <= d.fetch_date
    group by d.fetch_date, s.sensor_id
)
-- days_back_worst -> least filled sensors (the oldest chunk is the most recent record among all sensors)
-- days_back_best -> the most filled sensors (the oldest chunk is the oldest record among all sensors)
select
    fetch_date,
    count(*) as sensors,
    countif(oldest_so_far is null) as sensor_missing,
    date_diff(fetch_date, date(max(oldest_so_far)), day) as days_back_worst,
    date_diff(fetch_date, date(min(oldest_so_far)), day) as day_back_best
from reach
group by fetch_date
order by fetch_date
