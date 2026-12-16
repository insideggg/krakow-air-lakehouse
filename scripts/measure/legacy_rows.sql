select
    count(*) as rows_landed,
    count(distinct bronze_uri) as objects,
    count(distinct sensor_id) as sensors,
    min(fetch_date) as first_day,
    max(fetch_date) as last_day,
    countif(value is null) as null_values
from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
where starts_with(run_id, 'legacy-')
