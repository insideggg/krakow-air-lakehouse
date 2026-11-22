-- 0 rows means no duplications (top-1 newest row for each tuple [sensor_id, fetch_at]) -> passed
-- tuple example: (2750, 2026-11-15 15:20:00)
select
    sensor_id,
    measured_at_utc,
    count(*) as row_count
from {{ ref('fct_measurement_hourly') }}
group by sensor_id, measured_at_utc
having count(*) > 1
