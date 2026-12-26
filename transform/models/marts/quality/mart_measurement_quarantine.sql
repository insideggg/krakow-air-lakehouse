-- Grain: one row per sensor, measured hour, value and reason. A value fetched 70 times
-- (once per hourly run while it stays in the current window) is one row here.
-- A ticket, not a page: the pipeline worked, the instrument did not. The data-health tab
-- (Phase 5) shows this table; `airledger quality --date D` raises one ticket per sensor-day

select
    sensor_id,
    sensor_code,
    measured_at_utc,
    value,
    quarantine_reason,
    min(fetched_at) as first_fetched_at,
    max(fetched_at) as last_fetched_at,
    count(*) as times_fetched
from {{ ref('int_measurement_checks') }}
where quarantine_reason is not null
group by sensor_id, sensor_code, measured_at_utc, value, quarantine_reason
