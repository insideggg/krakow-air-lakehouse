-- Two versions of one station with overlapping validity would make every as-of join
-- return two rows for that station: the fan-out bug, caught at its source
select a.station_code, a.version_number, b.version_number as overlap_with
from {{ ref('dim_station') }} as a
inner join {{ ref('dim_station') }} as b
    on a.station_code = b.station_code
    and a.version_number < b.version_number
    and a.valid_from < b.valid_to
    and b.valid_from < a.valid_to
