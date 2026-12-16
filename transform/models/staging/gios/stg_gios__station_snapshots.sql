-- Grain: one row per station per metadata snapshot
select
    station_code,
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
    fetched_at,
    fetch_date,
    bronze_uri
from {{ source('air_raw', 'gios_station_snapshots') }}
