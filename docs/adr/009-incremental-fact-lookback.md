# ADR-009: The fact is incremental over a 3-day fetch-date lookback; older loads need a full refresh

Status: accepted, 7 Dec 2026.

## Context
Until Phase 3 the hourly job rebuilt `fct_measurement_hourly` from all of landing, 24 times
a day. Landing only grows, so the bytes scanned grew every day towards the 20 GiB/day
quota (Guideline 02 §9.5: the wall was ~3 months away). The fact's grain is one row per
sensor-hour; its winner rule is: unflagged first, newest fetch, then source_endpoint and
bronze_uri as tie-breaks.

## Decision
- `materialized='incremental'`, `unique_key=[sensor_id, measured_at_utc]` (MERGE on BigQuery,
  delete+insert on DuckDB), `on_schema_change='fail'`.
- Each run reads landing partitions with `fetch_date >= max(last_fetched_at) - 3 days`. The
  date is computed first with `run_query` and inlined as a literal, so BigQuery prunes
  partitions (a subquery in the filter would not prune).
- New rows are ranked **together with the current winners** for the sensor-hours they touch.
  The winner rule is associative, so best(old + new) = best(best(old) + new). Ranking new rows
  alone would let tonight's flagged guess replace a certain archival value.
- 3 days covers: the daily archival re-check (fetched 02:10, loaded the same night), one
  failed day re-run the next day, and clock skew. It is a var, so tests use 0.

## Consequences
- The hourly scan is ~3 days of landing plus the fact, instead of all of landing. It grows
  with the fact (~250k rows a year for 29 sensors), not with landing (~17 M rows a year).
- **The rule:** loading a fetch date older than the lookback (a replay, a legacy import, a
  backfill of old bronze) changes nothing in the fact until `airledger transform
  --full-refresh`. Pinned by `test_an_old_fetch_date_waits_for_a_full_refresh`, written into
  the runbook, and the replay command's docstring.
- The archival backfill is NOT such a load: its objects have today's fetch_date.
- **Adding a column to the fact is a migration, not a deploy.** The model reads its own
  target (`current_winners`), so a column the target lacks fails the SQL before dbt's
  `on_schema_change` runs (measured on DuckDB: `Binder Error ... bronze_uri`). Recipe:
  pause the hourly schedule, `ALTER TABLE ... ADD COLUMN`, deploy, full refresh, resume.
  `on_schema_change='fail'` so dbt never alters the table by itself. Pinned by
  `test_adding_a_fact_column_is_alter_then_full_refresh`.
- The Phase 3 deploy is the first such migration (`bronze_uri`); runbook "After deploying
  Phase 3".
- Equality with a full rebuild is tested on the DST night (incremental == full).

## Revisit
When the fact's own size dominates the scan (Małopolska hosted, or several years):
partition the fact by `date(measured_at_utc)`, cluster by `sensor_id`, and add
`incremental_predicates` so the MERGE reads only recent target partitions.
