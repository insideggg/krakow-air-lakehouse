select split(sensor_code, '-')[safe_offset(1)] as pollutant,
       count(*) as n,
       count(value) as with_value,
       countif(value < 0) as negatives,
       min(value) as min_v,
       approx_quantiles(value, 1000)[offset(999)] as p999,
       max(value) as max_v
from `airledger-1134b9.air_raw.gios_measurements_landed_v2`
group by 1 order by 1;
