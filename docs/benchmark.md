# Daylight Saving Time (DST)
## duckdb 2.0.0 & bigquery

| case | local (Warsaw) | kind | duckdb | bigquery | fold=0 | fold=1 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| normal winter hour | 2026-11-16 10:00:00 | normal | 2026-11-16 09:00 | 2026-11-16 09:00 | 2026-11-16 09:00 | 2026-11-16 09:00 |
| normal summer hour | 2026-07-16 10:00:00 | normal | 2026-07-16 08:00 | 2026-07-16 08:00 | 2026-07-16 08:00 | 2026-07-16 08:00 |
| fall-back 01:30 | 2026-10-25 01:30:00 | normal | 2026-10-24 23:30 | 2026-10-24 23:30 | 2026-10-24 23:30 | 2026-10-24 23:30 |
| fall-back 02:00 | 2026-10-25 02:00:00 | happens twice | 2026-10-25 01:00 | 2026-10-25 00:00 | 2026-10-25 00:00 | 2026-10-25 01:00 |
| fall-back 02:30 | 2026-10-25 02:30:00 | happens twice | 2026-10-25 01:30 | 2026-10-25 00:30 | 2026-10-25 00:30 | 2026-10-25 01:30 |
| fall-back 03:00 | 2026-10-25 03:00:00 | normal | 2026-10-25 02:00 | 2026-10-25 02:00 | 2026-10-25 02:00 | 2026-10-25 02:00 |
| spring 01:00 | 2027-03-28 01:00:00 | normal | 2027-03-28 00:00 | 2027-03-28 00:00 | 2027-03-28 00:00 | 2027-03-28 00:00 |
| spring 02:00 | 2027-03-28 02:00:00 | does not exist | 2027-03-28 01:00 | 2027-03-28 01:00 | 2027-03-28 01:00 | 2027-03-28 00:00 |
| spring 02:30 | 2027-03-28 02:30:00 | does not exist | 2027-03-28 01:30 | 2027-03-28 01:30 | 2027-03-28 01:30 | 2027-03-28 00:30 |
| spring 03:00 | 2027-03-28 03:00:00 | normal | 2027-03-28 01:00 | 2027-03-28 01:00 | 2027-03-28 01:00 | 2027-03-28 01:00 |

# Service app latency measurements

1. Cold-start request: **4.624047s**
2. Warm request: **0.281354s**

---

# After dev phase 1:
1. Sensors ingested per run, rows landed per run, fact rows after 24 hours

    | run_id                           | sensors | rows_landed |
    |:---------------------------------|:--------|:------------|
    | 20261122T171509Z-306488e0        | 29      | 1943        |
    | 20261122T161859Z-9bdb60a9        | 29      | 1914        |
    | 20261122T161510Z-dacddcc4        | 29      | 1914        |
    | 20261122T160141Z-435aa43b        | 29      | 1885        |
    | 20261122T154119Z-91a1650e        | 29      | 1885        |

    | fact_rows |
    |:----------|
    | 1943      |

2. Bronze object size per run, and the gzip ratio on real responses
    - gz 13179 B, raw 259249 B, **19.9x smaller than raw**
    - important: **not** a full record (72 * 29 rows); we measured: **(67 * 29 rows)** 
3. Wall time of ingest, load and dbt build, locally and in the hosted job (from the JSON logs)
    - locally (ingest/load/transform) → **2.613s/0.536s/4.953s**
    - hosted job                      → **6s/6s/16s** (1 table model, 7 data tests in 0 hours 0 minutes and 4.20 seconds (4.20s))
4. `executemany` against bulk load on your machine, 2,880 rows
    - duckdb 2.0.0, 2,880 rows, best of 5
      - executemany, one row per statement     **5362.3 ms**
      - bulk load (append_landing)             **44.6 ms**   **120x faster**
5. The DuckDB and BigQuery clock-change tables, side by side
    - Table in _#Daylight Saving Time (DST)_ section
6. Image sizes for pipeline and app
    - local images (uncompressed):
      - airledger/pipeline:TAG  **1.52GB**
      - airledger/app:TAG  **1.06GB**
    - Artifact Registry (GCP):
      - airledger/pipeline:TAG  **0.311GB**
      - airledger/app:TAG  **0.233GB**
7. First-request and warm-request time of the public URL
    - Measured in _#Service app latency measurements_ section
8. Bytes processed by one dbt build on BigQuery (shown in the job details)

    | jobs | bytes_processed | bytes_billed |
    |:-----|:----------------|:-------------|
    | 9    | 2603544         | 94371840     |
    
    **By one dbt build:** bytes_processed / jobs = ~2.48MiB / 9 = **0.275MiB**
    **Billing warning:** 10MiB is a floor for 1 execution, therefore we were billed ~90MiB for 9 jobs (each <10MiB)
9. Fast test suite time, full suite time
   - 37 passed, 2 deselected in 1.53s
   - 39 passed in 10.82s

# After dev phase 2 (measurements)
Machine: <CPU>, <cores>, <RAM> GiB, WSL2 Ubuntu 24.04, Python <x>, dbt <x>. Queries in `scripts/measure/`.

| # | Measurement                                                               | Value                                                                                                                     | How |
|---|---------------------------------------------------------------------------|---------------------------------------------------------------------------------------------------------------------------|--|
| 1 | Archival call, one 20-day chunk (median of n=[3, 5])                      | [n=3]: 21.8 s, 480 rows, 1 page<br/>[n=5]: 13.8 s, 480 rows, 1 page                                                       | time_archival_chunk.py |
| 1 | Production chunk cycle (median)                                           | For 3 consecutive days in production, the median is **12 s**                                                              | archival_nights.py |
| 1 | Calls per night: during backfill / steady state                           | 101-102 (2 metadata + 29 re-checks + 70-71 backfill chunks, 0 retries; 3-5 Dec) / 31 expected (2 + 29), measure on 11 Dec | archival_nights.py |
| 2 | Before fix: skipped per night, markers per night                          | expected: 0, ~70 (no plateau); production: no data (bug has been fixed before the deployment)                             | archival_nights.py, gcloud ls |
| 2 | After fix: markers after night 1 / 2 / 3                                  | `2026-12-03  new   71  total    71`<br/>`2026-12-04  new   71  total   142`<br/>`2026-12-05  new   70  total   212`       | gcloud ls |
| 2 | 90 days reached on (fetch_date)                                           | Fetch_at: 05.12.2026; records min/max (29 sensors) - 2013/2159 -> 90d<br/>The most recent record: [2026-09-07 11:00:00]   | coverage_by_night.sql |
| 2 | Fact hours per sensor, last 90 days (min) / with value                    | [sensor 16784]: 2013 of 2,160                                                                                             | fact_completeness_90d.sql |
| 3 | replay_bench: load / dbt (median)                                         | 11.25 s / 4.93 s                                                                                                          | scripts/replay_bench.py |
| 3 | replay_bench: landing / fact rows, identical                              | 336,168 / 6,873, True                                                                                                     | |
| 4 | Landing v1 vs v2: rows, days compared, all equal                          | _See below_                                                                                                               | landing_v1_vs_v2.sql |
| 5 | Legacy: files seen / imported / envelopes / rows landed                   | 292 (local) / 165 (landing) / 8091 / 292059 / 2026-11-15 - 2026-11-22                                                     | import-legacy, legacy_rows.sql |
| 6 | Correction summary after import (9 values, as_of = 07-12-2026 13:30:00+01) | -                                                                                                                         | correction_summary_as_of.sql |
| 6 | Correction summary after 7 days (9 values)                                | _See below_                                                                                                               | same |
| 7 | Flagged rows: landing / fact                                              | 0 / 0                                                                                                                     | flagged_rows.sql |
| 7 | 25 Oct 2026 Warsaw day, hours per sensor                                  | 25                                                                                                                        | dst_night_2026_10_25.sql |
| 8 | GiB billed/day (6 Dec, pipeline) / growth, share at the 10 MiB floor      | 6.34 / +0.43 per day (backfill runnning), ~0.24 after                                                                     | bq_daily_by_principal.sql |
| 8 | Fact build growth s, days to 20 GiB, N                                    | ~8.7 MiB/day (no backfill), ~49 d from 6 Dec (wall ~28 Jan 2027), N = 74 d (fetched of all time)                          | bq_fact_build_growth.sql |
| 9 | Małopolska: sensors, ingest s, bronze gz/raw, landing rows/run, N         | -                                                                                                                         |  |

### 4 - Landing v1 vs v2 comparison
+------------+---------+---------+------+--------------+<br/>
| fetch_date | v1_rows | v2_rows | diff | same_content |<br/>
+------------+---------+---------+------+--------------+<br/>
| 2026-11-22 |   22997 |   22997 |    0 |         true |<br/>
| 2026-11-23 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-24 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-25 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-26 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-27 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-28 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-29 |   42079 |   42079 |    0 |         true |<br/>
| 2026-11-30 |   42079 |   42079 |    0 |         true |<br/>
| 2026-12-01 |   42079 |   42079 |    0 |         true |<br/>
| 2026-12-02 |   36366 |   45965 | 9599 |        false | ← deployment day<br/>

### 6 - Correction summary table (after 7 days)
+--------------+-----------------------+-----------+-----------+------------------+-------------------+---------------------+----------------------+---------------------+<br/>
| sensor_hours | seen_twice_with_value | corrected | retracted | first_seen_early | late_filled_early | oldest_correction_h |   correction_rate    |   late_fill_rate    |<br/>
+--------------+-----------------------+-----------+-----------+------------------+-------------------+---------------------+----------------------+---------------------+<br/>
|       182657 |                 17054 |      1000 |        76 |            14268 |              3096 |                6072 | 0.058637269848715846 | 0.21698906644238855 |<br/>
+--------------+-----------------------+-----------+-----------+------------------+-------------------+---------------------+----------------------+---------------------+<br/>

# Phase 4: Airflow
1. > Backfill of 18–24 Dec 2026, run twice: 7/7 runs green, 0 archival API calls, 14 of 16 tables identical. The other two are append-only metadata snapshots, which grew by one snapshot because the range included the latest interval. The check also exposed a non-deterministic avg() in mart_pm10_daily, fixed with round(…, 6).
