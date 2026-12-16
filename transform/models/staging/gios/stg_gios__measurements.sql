-- Grain: one row per sensor, measured hour and fetch.
-- Staging is a thin, typed contract over the raw table: the only place downstream models
-- name it. measured_at_local stays here for audit; marts use measured_at_utc only
{{ config(tags=['hourly']) }}

select
    sensor_id,
    sensor_code,
    measured_at_utc,
    measured_at_local,
    value,
    local_time_issue,
    source_endpoint,
    fetched_at,
    fetch_date,
    run_id,
    bronze_uri
from {{ source('air_raw', 'gios_measurements_landed_v2') }}
