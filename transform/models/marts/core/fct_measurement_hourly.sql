-- Grain: one row per sensor per UTC hour (the hour's END, as GIOS labels it), holding the
-- value we trust most for that hour.
--
-- Which row wins, in order:
--   1. A row whose hour is certain beats a row flagged as a guess (local_time_issue).
--   2. The newest fetch: GIOS revises values, and the latest publication is the truth.
--   3. source_endpoint, then bronze_uri: makes the pick deterministic.
--
-- Incremental (Phase 3). Each run reads only the newest landing partitions and merges.
-- It is correct because "the best row" is associative: the best of (old rows + new rows)
-- equals the best of (yesterday's winner + new rows). So the merge ranks the new rows
-- TOGETHER WITH the current winner for the same sensor-hour. Ranking the new rows alone
-- would let tonight's flagged guess overwrite yesterday's certain archival value.
--
-- Adding a column: current_winners reads EVERY column from {{ this }}, so the SQL fails on
-- a target that lacks the new column, before dbt could append it. on_schema_change cannot
-- help; 'fail' keeps dbt from ever altering this table on its own. The recipe: pause the
-- schedule, ALTER TABLE ... ADD COLUMN, deploy, full refresh (ADR-009)
{{
    config(
        materialized='incremental',
        unique_key=['sensor_id', 'measured_at_utc'],
        on_schema_change='fail',
        tags=['hourly'],
    )
}}

-- since -> define from what point in time we start to treat fetches as new_rows (-3 days - /current window)
{% if is_incremental() %}
    {#- A literal date, computed before the query runs: BigQuery prunes landing partitions
        only for a constant filter. One small query on the fact, not on landing. -#}
    {% set watermark_sql %}
        select cast(
            {{ dbt.dateadd('day', -1 * var('fact_lookback_days'), 'max(last_fetched_at)') }}
            as date
        )
        from {{ this }}
    {% endset %}
    {% set since = run_query(watermark_sql).columns[0].values()[0] if execute else none %}
{% endif %}

-- using the watermark in BigQuery we fetch only the newest rows from gios_measurements_landed_v2 (3 days backward)
with new_rows as (

    select
        sensor_id,
        sensor_code,
        measured_at_utc,
        value,
        local_time_issue,
        source_endpoint,
        fetched_at,
        bronze_uri
    from {{ ref('int_measurement_checks') }}
    where quarantine_reason is null
    {% if is_incremental() and since is not none %}
    and fetch_date >= '{{ since }}'
    {% endif %}

),

-- fetch the current reliable row (`sensor_id` per `measured_at_utc`) from landed_v2 table
-- only for rows(hours) which have been touched in `new_rows`
{% if is_incremental() %}
current_winners as (

    -- Yesterday's winner for every sensor-hour the new rows touch
    select
        f.sensor_id,
        f.sensor_code,
        f.measured_at_utc,
        f.value,
        f.local_time_issue,
        f.source_endpoint,
        f.last_fetched_at as fetched_at,
        f.bronze_uri
    from {{ this }} as f
    where exists (
        select 1
        from new_rows as n
        where n.sensor_id = f.sensor_id and n.measured_at_utc = f.measured_at_utc
    )

),

-- combines all rows into one pool for concrete affected date (e.g. 2026-10-25 00:00)
candidates as (

    select * from new_rows
    union all
    select * from current_winners

),
{% else %}
candidates as (

    select * from new_rows

),
{% endif %}

-- and finally we rank this pool of candidates -> the unflagged rows win
-- tie regulation -> fetched_at (the newest certain evidence)
-- source_endpoint, bronze_uri -> for deterministic pick
ranked as (

    select
        *,
        row_number() over (
            partition by sensor_id, measured_at_utc
            order by
                case when local_time_issue is null then 0 else 1 end,
                fetched_at desc,
                source_endpoint,
                bronze_uri
        ) as pick
    from candidates

)

select
    sensor_id,
    sensor_code,
    measured_at_utc,
    value,
    local_time_issue,
    source_endpoint,
    fetched_at as last_fetched_at,
    bronze_uri
from ranked
where pick = 1
