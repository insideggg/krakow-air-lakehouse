-- Grain: one row per sensor per metadata snapshot
select
    sensor_code,
    station_code,
    indicator,
    averaging_time,
    opened_on,
    closed_on,
    fetched_at,
    fetch_date,
    bronze_uri
from {{ source('air_raw', 'gios_sensor_snapshots') }}
