-- One hourly fact build: how many bytes it really processes, per day. Its daily growth is s.
select
  date(creation_time) as day,
  count(*) as builds,
  round(approx_quantiles(total_bytes_processed, 2)[offset(1)] / pow(1024, 2), 1)
    as median_mib_processed,
  round(avg(total_bytes_billed) / pow(1024, 2), 1) as avg_mib_billed
from `region-europe-central2`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
where creation_time >= timestamp_sub(current_timestamp(), interval 10 day)
  and job_type = 'QUERY'
  and statement_type = 'CREATE_TABLE_AS_SELECT'
  and query like '%fct_measurement_hourly%'
  and query not like '%air_gold_ci%'
group by day
order by day
