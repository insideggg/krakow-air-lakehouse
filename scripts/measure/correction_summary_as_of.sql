-- mart_correction_summary as it would have been at `as_of`.
-- Validate it once: with as_of = current_timestamp(), right after a fresh `transform`,
-- every column must equal air_gold.mart_correction_summary
declare as_of timestamp default current_timestamp(); -- '2026-12-02 20:22:55+00' last legacy-*

with fetches as (
    select sensor_id, measured_at_utc, value, fetched_at, bronze_uri
    from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
    where local_time_issue is null and fetched_at <= as_of
),
sequenced as (
    select
        *,
        row_number() over w as nth_seen,
        lag(value) over w as previous_value
    from fetches
    window w as (partition by sensor_id, measured_at_utc order by fetched_at, bronze_uri)
),
classified as (
    select
        *,
        case
            when nth_seen = 1 then 'first_seen'
            when previous_value is null and value is not null then 'late_fill'
            when previous_value is not null and value is null then 'retraction'
            when previous_value != value then 'correction'
            else 'unchanged'
        end as change_kind
    from sequenced
),
per_hour as (
    select
        sensor_id,
        measured_at_utc,
        countif(value is not null) as fetches_with_value,
        max(if(nth_seen = 1,
            datetime_diff(cast(fetched_at as datetime), cast(measured_at_utc as datetime), minute),
            null)) as first_seen_after_min,
        max(if(change_kind = 'late_fill', 1, 0)) as had_late_fill,
        max(if(change_kind = 'correction', 1, 0)) as had_correction,
        max(if(change_kind = 'retraction', 1, 0)) as had_retraction,
    from classified
    group by sensor_id, measured_at_utc
),
totals as (
    select
        count(*) as sensor_hours,
        countif(fetches_with_value >= 2) as seen_twice_with_value,
        sum(had_correction) as corrected,
        sum(had_retraction) as retracted,
        countif(first_seen_after_min <= 60) as first_seen_early,
        sum(if(first_seen_after_min <= 60, had_late_fill, 0)) as late_filled_early
    from per_hour
),
ages as (
    select max(datetime_diff(cast(fetched_at as datetime), cast(measured_at_utc as datetime), hour))
        as oldest_correction_h
    from classified
    where change_kind = 'correction'
)
select
    totals.*,
    ages.oldest_correction_h,
    safe_divide(corrected, seen_twice_with_value) as correction_rate,
    safe_divide(late_filled_early, first_seen_early) as late_fill_rate
from totals
cross join ages
