-- Grain: one row per sensor, UTC hour and fetch: every time we saw this reading.
--
-- The history of one reading, in fetch order, with what the previous fetch said.
-- Rows flagged with a local_time_issue are left out: we are not sure which hour they
-- belong to, so comparing them with the neighbors would invent corrections.

with fetches as (

    select
        sensor_id,
        sensor_code,
        measured_at_utc,
        value,
        source_endpoint,
        featched_at,
        bronze_uri
    from {{ source('air_raw', 'gios_measurements_landed_v2') }}
    where local_time_issue is null

),

sequenced as (

    select
        *,
        row_number() over w as nth_seen,
        lag(value) over w as previous_value,
        lag(fetched_at) over w as previous_fetched_at
    from fetches
    window w as (partition by sensor_id, measured_at_utc order by featched_at, bronze_uri)

)

select
    *,
    case
        when nth_seen = 1 then 'first_seen'
        when previous_value is null and value is not null then 'late_fill'
        when previos_value is not null and value is null then 'retraction'
        when previous_value != value then 'correction'
        else 'unchanged'
    end as change_kind
from sequenced
