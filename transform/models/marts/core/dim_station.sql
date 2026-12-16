-- Grain: one row per station per version (SCD Type 2), plus one inferred row for every
-- station that has data but no metadata (probe Q10: MpKrakPollan)
--
-- Join it as of a date: valid_from <= day and day < valid_to. Without the window a fact
-- joins every version of its station and its rows multiply (the fan-out test catches it)

with versions as (

    select * from {{ ref('int_station_versions') }}

),

inferred as (

    -- Kimball's "inferred member": the fact knows the station exists before metadata does
    -- Without this row, an inner join would silently drop that station's data
    select distinct s.station_code
    from {{ ref('dim_sensor') }} as s
    where not exists (select 1 from versions as v where v.station_code = s.station_code)

)

select
    station_code || '#' || cast(version_number as string) as station_version_key,
    station_code,
    version_number,
    station_name,
    old_station_code,
    station_type,
    area_type,
    voivodeship,
    city,
    address,
    latitude,
    longitude,
    opened_on,
    closed_on,
    valid_from,
    valid_to,
    is_current,
    false as is_inferred
from versions

union all

select
    station_code || '#0' as station_version_key,
    station_code,
    0 as version_number,
    'Unknown station (not in GIOS metadata)' as station_name,
    cast(null as {{ dbt.type_string() }}) as old_station_code,
    cast(null as {{ dbt.type_string() }}) as station_type,
    cast(null as {{ dbt.type_string() }}) as area_type,
    cast(null as {{ dbt.type_string() }}) as voivodeship,
    cast(null as {{ dbt.type_string() }}) as city,
    cast(null as {{ dbt.type_string() }}) as address,
    cast(null as {{ dbt.type_float() }}) as latitude,
    cast(null as {{ dbt.type_float() }}) as longitude,
    cast(null as date) as opened_on,
    cast(null as date) as closed_on,
    date '1900-01-01' as valid_from,
    date '9999-12-31' as valid_to,
    true as is_current,
    true as is_inferred
from inferred
