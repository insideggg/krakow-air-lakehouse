-- Expected: 0 and 0
-- No 'current' endpoint fetch in landing covers 25 Oct.
-- 'archival' endpoint should not produce DST issues by definition.
select source_endpoint, local_time_issue, count(*) as rows_with_issue
from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
where local_time_issue is not null
group by source_endpoint, local_time_issue;

select count(*) as flagged_fact_rows
from `airledger-1134b9.air_gold.fct_measurement_hourly`
where local_time_issue is not null;
