-- Grain: one row for the whole history. The two numbers that set the re-pull window.
--
--   correction_rate = sensor-hours whose value changed (value -> other value)
--                     / sensor-hours with a value seen at least twice
--   late_fill_rate  = late fills / sensor-hours first seen <= 60 min after their hour
--
--   oldest_correction_h = the oldest a reading has been when its value changed:
--                     the re-pull window must reach at least this far back (ADR-007)
--
-- The second denominator matters: a reading first seen hours after its hour already
-- looks filled, so counting it would make late fills look rarer than they are

with per_hour as (

    select
        sensor_id,
        measured_at_utc,
        count(*) as fetches,
        count(value) as fetches_with_value,
        max(case when nth_seen = 1
            then {{ dbt.datediff('measured_at_utc', 'fetched_at', 'minute') }} end
        ) as first_seen_after_min,
        max(case when change_kind = 'late_fill' then 1 else 0 end) as had_late_fill,
        max(case when change_kind = 'correction' then 1 else 0 end) as had_correction,
        max(case when change_kind = 'retraction' then 1 else 0 end) as had_retraction
    from {{ ref('int_reading_fetches') }}
    group by sensor_id, measured_at_utc

),

totals as (

    select
        count(*) as sensors_hours,
        sum(case when fetches_with_value >= 2 then 1 else 0 end) as seen_twice_with_value,
        sum(had_correction) as corrected,
        sum(had_retraction) as retracted,
        sum(case when first_seen_after_min <= 60 then 1 else 0 end) as first_seen_early,
        sum(case when first_seen_after_min <= 60 then had_late_fill else 0 end) as late_filled_early
    from per_hour

),

ages as (

    select max(hours_after_measured) as oldest_correction_h
    from {{ ref('mart_value_changes') }}
    where change_kind = 'correction'

)

select
    totals.*,
    ages.oldest_correction_h,
    1.0 * corrected / nullif(seen_twice_with_value, 0) as correction_rate,
    1.0 * late_filled_early / nullif(first_seen_early, 0) as late_fill_rate
from totals cross join ages
