-- Warsaw's 25 Oct 2026 had 25 hours. Labels mark the hour's END, so the local day is the
-- labels after 24 Oct 22:00 UTC up to and including 25 Oct 23:00 UTC
select sensor_id, count(*) as hours, countif(source_endpoint = 'archival') as from_archival
from `airledger-1134b9.air_gold.fct_measurement_hourly`
where measured_at_utc > timestamp '2026-10-24 22:00:00+00'
    and measured_at_utc <= timestamp '2026-10-25 23:00:00+00'
group by sensor_id
order by hours
