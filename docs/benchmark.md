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
