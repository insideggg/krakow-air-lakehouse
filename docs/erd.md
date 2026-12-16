# Air Ledger star schema (Phase 3)

Every table's grain is one sentence in its dbt YAML; `test_every_model_and_seed_documents_its_grain`
fails the build when one is missing. Rendered by GitHub; the lineage graph is on the docs site.

```mermaid
erDiagram
    FCT_MEASUREMENT_HOURLY }o--|| DIM_SENSOR : "sensor_id"
    FCT_MEASUREMENT_HOURLY }o..|| DIM_DATE : "date(measured_at_utc)"
    DIM_SENSOR }o--|| DIM_POLLUTANT : "pollutant_code"
    DIM_SENSOR }o..|{ DIM_STATION : "station_code, as of a date"
    MART_PM10_DAILY }o--|| DIM_STATION : "station_version_key"

    FCT_MEASUREMENT_HOURLY {
        int64 sensor_id PK "with measured_at_utc"
        timestamp measured_at_utc PK "END of the hour, UTC"
        float64 value "null = published as missing"
        string local_time_issue "ambiguous | nonexistent | null"
        string source_endpoint "current | archival"
        timestamp last_fetched_at
        string bronze_uri "lineage to the raw body"
    }
    DIM_SENSOR {
        int64 sensor_id PK
        string sensor_code UK "MpKrakAlKras-PM10-1g"
        string station_code "parsed"
        string pollutant_code FK "parsed"
        bool in_metadata
    }
    DIM_STATION {
        string station_version_key PK "station_code#version"
        string station_code "natural key"
        int version_number "0 = inferred member"
        string station_name
        date valid_from "inclusive"
        date valid_to "exclusive, 9999-12-31 if current"
        bool is_current
        bool is_inferred
    }
    DIM_POLLUTANT {
        string pollutant_code PK
        float64 eu_daily_limit_ug_m3
        int eu_daily_limit_max_days_per_year
    }
    DIM_DATE {
        date date_day PK
        int iso_weekday
        bool is_heating_season
    }
    MART_PM10_DAILY {
        int64 sensor_id PK "with report_date"
        date report_date PK
        int hours_with_value
        bool is_valid_day ">= 18 of 24"
        float64 daily_mean_ug_m3
        bool exceeds_daily_limit
    }
```

Dotted lines are joins without a foreign-key test: `dim_date` is a calendar the marts
left-join, and `dim_station` is joined **as of a date**, never on `station_code` alone.
