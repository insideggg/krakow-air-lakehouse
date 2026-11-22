-- one row per sensor per UTC hour, holding the newest published value.
--
-- Phase 1 keeps the whole transformation in this one model. Phase 3 splits it
-- into staging -> intermediate -> mart. The name and the columns the app reads
-- do not change when that happens.

-- QUALIFY row_number() over (...) = 1 could be used
-- but row_number() over () is a CTE form which is versatile in every engine
with ranked as (

    select
        sensor_id,
        sensor_code,
        measured_at_local,
        value,
        fetched_at,
        row_number() over (
            partition by sensor_id, measured_at_local
            order by fetched_at desc
        ) as fetch_rank
    from {{ source('air_raw', 'gios_measurements_landed') }}
    where source_endpoint = 'current'

)

select
    sensor_id,
    sensor_code,
    {{ local_to_utc('measured_at_local', "'Europe/Warsaw'") }} as measured_at_utc,
    measured_at_local,
    value,
    fetched_at as last_fetched_at
from ranked
where fetch_rank = 1
