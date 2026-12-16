-- Grain: one row per sensor we ingest (SCD Type 1: current attributes only)
--
-- The sensor code carries station, pollutant and averaging: MpKrakAlKras-PM10-1g. It is
-- parsed here and nowhere else. Metadata adds opening and closing dates when it knows the
-- sensor; a sensor missing from metadata still gets a row (in_metadata = false)

with seen as (

    select
        sensor_id,
        sensor_code,
        min(measured_at_utc) as first_hour,
        max(measured_at_utc) as last_hour
    from {{ ref('stg_gios__measurements') }}
    group by sensor_id, sensor_code

),

latest_metadata as (

    select
        sensor_code,
        indicator,
        averaging_time,
        opened_on,
        closed_on,
        row_number() over (
            partition by sensor_code order by fetched_at desc, bronze_uri desc
        ) as nth_newest
    from {{ ref('stg_gios__sensor_snapshots') }}

)

select
    s.sensor_id,
    s.sensor_code,
    -- nullif: a missing part is '' on DuckDB and NULL on BigQuery; make both NULL
    nullif({{ dbt.split_part('s.sensor_code', "'-'", 1) }}, '') as station_code,
    nullif({{ dbt.split_part('s.sensor_code', "'-'", 2) }}, '') as pollutant_code,
    nullif({{ dbt.split_part('s.sensor_code', "'-'", 3) }}, '') as averaging_code,
    m.indicator,
    m.averaging_time,
    m.opened_on,
    m.closed_on,
    m.sensor_code is not null as in_metadata,
    s.first_hour,
    s.last_hour
from seen as s
left join latest_metadata as m
    on m.sensor_code = s.sensor_code and m.nth_newest = 1
