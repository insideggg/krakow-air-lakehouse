-- Rung 6 check per fetch date: row counts AND an order-independent content checksum.
-- Equal counts can hide different rows; equal checksums cannot (in practice).
-- Legacy rows (Phase 0 collector) were never in v1, so they are left out of v2 here
--
-- No longer exists in the project: airledger-1134b9.air_raw.gios_measurements_landed

with v1 as (
    select
        fetch_date,
        count(*) as n,
        sum(mod(farm_fingerprint(concat(
            cast(sensor_id as string), '|',
            cast(measured_at_local as string), '|',
            ifnull(cast(value as string), 'null'), '|',
            cast(unix_micros(fetched_at) as string), '|',
            bronze_uri
        )), 1000000007)) as checksum
    from `airledger-1134b9.air_raw.gios_measurements_landed`
    group by fetch_date
),
v2 as (
    select
        fetch_date,
        count(*) as n,
        sum(mod(farm_fingerprint(concat(
            cast(sensor_id as string), '|',
            cast(measured_at_local as string), '|',
            ifnull(cast(value as string), 'null'), '|',
            cast(unix_micros(fetched_at) as string), '|',
            bronze_uri
        )), 1000000007)) as checksum
    from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
    where source_endpoint = 'current' and not starts_with(run_id, 'legacy-')
    group by fetch_date
)
select
    fetch_date,
    v1.n as v1_rows,
    v2.n as v2_rows,
    v2.n - v1.n as diff,
    v1.checksum = v2.checksum as same_content
from v1
full outer join v2 using (fetch_date)
order by fetch_date
