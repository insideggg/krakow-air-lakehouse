-- Grain: one row per sensor, measured hour and fetch (as landing), with a quality verdict.
-- Every landed reading is judged once, here. quarantine_reason is NULL for a usable value
-- (a NULL value is not a fault: it is GIOŚ publishing "no reading"). The fact takes only
-- the NULL-reason rows; mart_measurement_quarantine keeps the rest, with the reason.
--
-- The rules are data (seed: pollutants.max_plausible_ug_m3), reviewed like code. Tagged
-- hourly: the hourly build creates this view before the fact reads it
{{ config(tags=['hourly']) }}

with readings as (

    select
        m.*,
        nullif({{ dbt.split_part('m.sensor_code', "'-'", 2) }}, '') as pollutant_code
    from {{ ref('stg_gios__measurements') }} as m

)

select
    r.sensor_id,
    r.sensor_code,
    r.measured_at_utc,
    r.value,
    r.local_time_issue,
    r.source_endpoint,
    r.fetched_at,
    r.fetch_date,
    r.bronze_uri,
    case
        when r.value is null then null
        when r.value < 0 then 'negative'
        when r.value > p.max_plausible_ug_m3 then 'above_plausible_max'
    end as quarantine_reason
from readings as r
left join {{ ref('pollutants') }} as p on p.pollutant_code = r.pollutant_code
