-- The newest non-null value per sensor, with a deterministic tie-breaker
-- B01: top-N per group. QUALIFY filters on a window function without a subquery
-- (DuckDB and BigQuery; on BigQuery keep the `where true`, which older releases required)
select
    f.sensor_id,
    s.sensor_code,
    f.measured_at_utc,
    f.value
from air_gold.fct_measurement_hourly as f
inner join air_gold.dim_sensor as s on s.sensor_id = f.sensor_id
where f.value is not null
qualify row_number() over (
    partition by f.sensor_id
    order by f.measured_at_utc desc, f.last_fetched_at desc
) = 1
order by f.sensor_id
