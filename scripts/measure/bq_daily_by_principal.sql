select
  date(creation_time) as day,
  user_email,
  count(*) as jobs,
  countif(total_bytes_billed = 10485760) as at_10mib_floor,
  round(sum(total_bytes_processed) / pow(1024, 3), 3) as gib_processed,
  round(sum(total_bytes_billed) / pow(1024, 3), 3) as gib_billed
from `region-europe-central2`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
where creation_time >= timestamp(date_sub(current_date(), interval 7 day))
  and creation_time < timestamp(current_date())
  and job_type = 'QUERY'
group by rollup (day, user_email)
order by day, user_email
