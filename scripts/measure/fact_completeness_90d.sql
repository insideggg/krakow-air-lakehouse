-- Hours per sensor over the last 90 complete UTC days. Labels mark the hour's END,
-- so the window is (D-90 00:00, D 00:00] and full coverage is 90 * 24 = 2,160 rows
select
    sensor_id,
    count(*) as hours,
    countif(value is not null) as hours_with_value,
    min(measured_at_utc) as first_hour
from `airledger-1134b9.air_gold.fct_measurement_hourly`
where measured_at_utc > timestamp(date_sub(current_date(), interval 90 day))
    and measured_at_utc <= timestamp(current_date())
group by sensor_id
order by hours
