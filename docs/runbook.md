# Runbook additions, Phase 3

Append these sections to `docs/runbook.md`.

## After deploying Phase 3 (once): a fact migration
The new fact reads `bronze_uri` from the existing table, which Phase 2 built without it.
Deploying without step 2 fails the smoke test and rolls back (reproduced on DuckDB).
1. Pause the hourly schedule, so no Phase 2 run rebuilds the table mid-migration:
   `gcloud scheduler jobs pause airledger-pipeline-hourly --location europe-central2`
2. `bq query --use_legacy_sql=false 'alter table air_gold.fct_measurement_hourly add column bronze_uri string'`
3. Merge the PR. CI deploys; the smoke test's run creates the (empty) metadata tables and
   the staging view and merges into the fact.
4. Load the metadata history already in bronze. The archival job loads only each night's
   own snapshot, so the snapshots taken since Phase 2 are not in the warehouse yet:
   `gcloud storage ls gs://<project>-air-bronze/bronze/gios/metadata/ | head -1` gives the
   first date, then
   `gcloud run jobs execute airledger-pipeline --region europe-central2 --args replay,--since,<that date> --wait`.
   Measurement objects are skipped (already loaded); metadata objects load.
5. `make full-refresh`: every model from all of landing; `bronze_uri` filled for old rows.
6. `gcloud scheduler jobs resume airledger-pipeline-hourly --location europe-central2`
7. Check:
   `select count(*), countif(bronze_uri is null) from air_gold.fct_measurement_hourly`
   (second number 0), and
   `select station_code from air_gold.dim_station where is_inferred` (expect MpKrakPollan only).

## Adding a column to the fact (any time later)
The same recipe: steps 1, 2 (your column), 3, 5, 6. Never rely on `on_schema_change`.

## The full-refresh rule
The fact reads only landing partitions newer than (newest fetch in the fact - 3 days).
After loading anything older — `replay --since` more than 3 days back, `import-legacy`,
re-landing old bronze — run `transform --full-refresh`. Cost: one scan of all landing
(the same as one Phase 2 hourly run).

## Metadata contract broke
Symptom: archival job exits 1, log `metadata contract broken` with the field.
Facts keep flowing; dims keep yesterday's versions. Download the newest metadata object,
run `uv run python scripts/check_metadata_keys.py <stations.json> <sensors.json>`, fix the alias in
`contracts.py`, deploy, then `replay --since <first broken date>` (metadata only changes).

## Freshness
`make freshness` (dev) or with `AIRLEDGER_DBT_TARGET=prod`. Warn after 2 h, error after 6 h,
on `fetched_at` in landing. Phase 4 turns this into an alert.

## Docs site
Published by the `docs` job on every merge to `main`:
https://insideggg.github.io/krakow-air-lakehouse/ — local copy: `make docs`.

# Runbook additions, Phase 4

Append these sections to `docs/runbook.md`.

## After deploying Phase 4 (once): seed column + fact filter

Two changes need a full rebuild: the `pollutants` seed has a new column
(`max_plausible_ug_m3`), and the fact now skips quarantined rows. Measured on a Phase 3
warehouse: a normal build fails to load the seed (26 nodes skipped), and an hourly build
fails with `Binder Error: ... max_plausible_ug_m3`. `--full-refresh` fixes both.
The CI smoke test runs the hourly `pipeline` job, so a plain merge FAILS the smoke test and
rolls back. The fix is to migrate the warehouse BEFORE the merge, from your laptop, with the
new code. The migration is not backward compatible: the Phase 3 image's full build would
fail on the seed the same way in reverse. So a rollback to Phase 3 = pause, run that image's
`transform --full-refresh`, resume. The schedules stay paused from step 1 to step 4.

1. Pause BOTH schedules (no run may touch the warehouse mid-migration):
   `gcloud scheduler jobs pause airledger-pipeline-hourly --location europe-central2`
   `gcloud scheduler jobs pause airledger-archival-daily --location europe-central2`
2. On the PR branch, full refresh against prod (your gcloud ADC login is enough):
   `AIRLEDGER_WAREHOUSE=bigquery AIRLEDGER_DBT_TARGET=prod AIRLEDGER_GCP_PROJECT=airledger-1134b9 uv run airledger transform --full-refresh`
   Expect `ERROR=0`; one WARN from `assert_newest_48_hours_complete` is fine while paused.
3. Merge the PR. CI deploys; the smoke test's hourly build now passes.
4. Resume both schedules:
   `gcloud scheduler jobs resume airledger-pipeline-hourly --location europe-central2`
   `gcloud scheduler jobs resume airledger-archival-daily --location europe-central2`
5. Check in BigQuery:
   `select count(*) from air_gold.fct_measurement_hourly where value < 0` → 0;
   `select quarantine_reason, count(*) from air_gold.mart_measurement_quarantine group by 1`;
   `select report_date, countif(not meets_daily_rule) from air_gold.mart_sensor_completeness_daily group by 1 order by 1 desc limit 7`.
6. The next 02:10 archival run uses the new recheck (`archival_recheck` markers, 3-day window
   ending yesterday). Its first run per sensor makes the same number of calls as before.

## Backfill day D (re-run an interval)

- Local Airflow: `make backfill FROM=2026-12-01 TO=2026-12-07`. The DAG must be UNPAUSED:
  backfill runs on a paused DAG stay queued forever, with no error (Airflow 3.4.1 source:
  the queued-run query requires `is_paused == false`).
- Hosted: `gcloud run jobs execute airledger-archival --region europe-central2 --args archival,--date,2026-12-03,--no-backfill --wait`.
- Prove it reproduced the tables: `make checksums > before.json`, backfill, `make checksums > after.json`,
  `diff before.json after.json` (no output = identical). A re-run of a day with markers makes
  zero API calls; the fake-API rehearsal measured 0 calls for 7 days.

## Alerts: who looks at what

`air_raw.pipeline_alerts` is the single inbox.

| severity | check_name | raised by | what to do |
| :--- | :--- | :--- | :--- |
| page | freshness_slo_breached | Airflow hourly `freshness` (landing > 2 h old) | now: is the API down (curl it), or our job (logs)? |
| page | no_data_for_day | `quality --date D` (zero rows for D) | now: same as above, for a whole day |
| ticket | task_failed / command_failed | a failed Airflow task (after retries) / Cloud Run job | this week: read the log; usually the next run healed it |
| ticket | completeness_below_rule | `quality` (sensor-day < 18 hours with a value) | this week: GIOŚ gap or ours? compare with their site |
| ticket | values_quarantined | `quality` (impossible values for a sensor-day) | this week: real fault or a threshold to tune in the seed |

Query: `select severity, check_name, subject, run_id, message, fetched_at from air_raw.pipeline_alerts order by fetched_at desc limit 20`.

## The drill (block the API for three hours), local Airflow

1. Write down the time. `make drill-start` (Variable `gios_base_url` → a black-hole IP).
2. Expect, per hourly run: `pipeline` retries (5, 10 min) then fails → ONE ticket per day
   (`task_failed`, keyed per task per day); `freshness` runs anyway; once landing is > 2 h
   old it fails → ONE page per day (`freshness_slo_breached`); the run is red (watcher task).
3. Screenshot: Grid view (red runs), the alert rows, `dbt source freshness` ERROR STALE.
4. After 3 h: `make drill-stop`. The next hourly run fetches the current endpoint's ~72 h
   window, so the 3 missing hours come back without a backfill.
5. Screenshot: the green run, `mart_sensor_completeness_daily` for today back to 24/24 after
   the hours are published, freshness PASS. Note the recovery time in the README.
