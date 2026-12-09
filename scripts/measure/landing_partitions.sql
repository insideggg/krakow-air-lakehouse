select
  partition_id as fetch_date,
  total_rows,
  round(total_logical_bytes / pow(1024, 2), 1) as mib
from `airledger-1134b9.air_raw.INFORMATION_SCHEMA.PARTITIONS`
where table_name = 'gios_measurements_landed_v2'
order by partition_id
