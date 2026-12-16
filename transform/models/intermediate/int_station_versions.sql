-- Grain: one row per station per version: a run of consecutive daily snapshots in which
-- every tracked attribute is the same. SCD Type 2 built by hand from the snapshot history.
--
-- Why not a dbt snapshot: a snapshot records changes only while it runs, and its table is
-- state that cannot be rebuilt. Landing already keeps every daily snapshot, so versions are
-- a pure function of landing: replaying bronze rebuilds them exactly (ADR-008)

with ranked_within_day as (

    -- At most one snapshot per station per day: the last one. Two versions on one day
    -- would give a zero-length validity interval
    select
        *,
        row_number() over (
            partition by station_code, fetch_date
            order by fetched_at desc, bronze_uri desc
        ) as nth_today
    from {{ ref('stg_gios__station_snapshots') }}

),

daily as (

    select * from ranked_within_day where nth_today = 1

),

changes as (

    -- Gaps and islands: a row starts a new version when any tracked attribute differs
    -- from the previous day's row. IS DISTINCT FROM treats NULL = NULL as "no change"
    select
        *,
        case
            when row_number() over w = 1 then 1
            when station_name is distinct from lag(station_name) over w then 1
            when old_station_code is distinct from lag(old_station_code) over w then 1
            when station_type is distinct from lag(station_type) over w then 1
            when area_type is distinct from lag(area_type) over w then 1
            when city is distinct from lag(city) over w then 1
            when address is distinct from lag(address) over w then 1
            when latitude is distinct from lag(latitude) over w then 1
            when longitude is distinct from lag(longitude) over w then 1
            when opened_on is distinct from lag(opened_on) over w then 1
            when closed_on is distinct from lag(closed_on) over w then 1
            else 0
        end as starts_version
    from daily
    window w as (partition by station_code order by fetch_date)

),

numbered as (

    select
        *,
        sum(starts_version) over (
            partition by station_code order by fetch_date
            rows between unbounded preceding and current row
        ) as version_number
    from changes

),

versions as (

    -- Within version every tracker attribute is equal, so max() just picks it
    select
        station_code,
        version_number,
        max(station_name) as station_name,
        max(old_station_code) as old_station_code,
        max(station_type) as station_type,
        max(area_type) as area_type,
        max(voivodeship) as voivodeship,
        max(city) as city,
        max(address) as address,
        max(latitude) as latitude,
        max(longitude) as longitude,
        max(opened_on) as opened_on,
        max(closed_on) as closed_on,
        min(fetch_date) as first_seen_on,
        max(fetch_date) as last_seen_on,
        count(*) as snapshot_days
    from numbered
    group by station_code, version_number

)

select
    *,
    -- the first version is assumed to hold since before our history began: facts from the
    -- backfill (2025) must join a version, and we have no older metadata to say otherwise
    case when version_number = 1 then date '1900-01-01' else first_seen_on end as valid_from,
    coalesce(
        lead(first_seen_on) over (partition by station_code order by version_number),
        date '9999-12-31'
    ) as valid_to,
    lead(first_seen_on) over (partition by station_code order by version_number) is null
        as is_current
from versions
