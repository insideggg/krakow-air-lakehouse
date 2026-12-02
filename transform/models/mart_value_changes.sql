-- Grain: one row per change of a published value (sensor, UTC hour, fetch).
-- The correction log: old value -> new value, and when we noticed.

select
    sensor_id,
    sensor_code,
    measured_at_utc,
    change_kind,
    previous_value,
    value as new_value,
    previous_fetched_at,
    fetched_at as noticed_at,
    -- how old the reading was when it changed, its maximum sets the re-pull window (ADR-007)
    {{ dbt.datediff('measured_at_utc', 'fetched_at', 'hour') }} as hours_after_measured,
    source_endpoint,
    bronze_uri
from {{ ref('int_reading_fetches') }}
where change_kind in ('late_fill', 'retraction', 'correction')
