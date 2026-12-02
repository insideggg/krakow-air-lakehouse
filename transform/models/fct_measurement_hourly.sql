-- one row per sensor per UTC hour, holding the newest published value (we trust the more).
--
-- measured_at_utc arrives from the loader (ADR-004): dbt no longer converts time zones,
-- so DuckDB and BigQuery cannot disagree about the clock-change hours

-- Which row wins, in order:
--   1. A row whose hour is certain beats a row flagged as a guess (local_time_issue).
--      On the October night the current endpoint's 02:00 is a guess; the `archival`
--      endpoint, in fixed UTC+01:00, later supplies both 02:00 hours unflagged -> local_time_issue = null.
--      So these fetch must prevail over another newer fetch of `uncertain` hours which still present in the fetch window.
--   2. The newest fetch: GIOS revises values, and the latest publication is the truth.
--   3. source_endpoint, then bronze_uri: never needed for real data, but it makes the
--      pick deterministic, so two builds over the same landing give the same table

-- QUALIFY row_number() over (...) = 1 could be used
-- but row_number() over () is a CTE form which is versatile in every engine
with ranked as (

    select
        sensor_id,
        sensor_code,
        measured_at_utc,
        value,
        local_time_issue,
        source_endpoint,
        fetched_at,
        row_number() over (
            partition by sensor_id, measured_at_local
            order by
                case when local_time_issue is null then 0 else 1 end,
                fetched_at desc,
                source_endpoint,
                bronze_uri
        ) as pick
    from {{ source('air_raw', 'gios_measurements_landed_v2') }}

)

select
    sensor_id,
    sensor_code,
    measured_at_utc,
    value,
    local_time_issue,
    source_endpoint,
    fetched_at as last_fetched_at
from ranked
where pick = 1
