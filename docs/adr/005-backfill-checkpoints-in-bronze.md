# ADR-005: Backfill checkpoints are marker objects in bronze, not a warehouse table

Status: accepted, Phase 2.

## Context
The archival backfill makes about 550 calls for a year of 29 sensors at 2 calls a minute
(probe Q8, Q9), so it runs across several days and will be interrupted. It needs a record
of finished chunks. The playbook says "checkpoint table".

## Decision
After a chunk's data object is written to bronze, the backfill writes a small marker object
`_checkpoints/archival_backfill/sensor_id=<id>/<first>-<last>.ndjson.gz` with the data
object's URI. A run lists the markers and skips those chunks.

## Why not a table
- Two systems written per chunk (bucket and warehouse) is the dual-write problem: one can
  succeed while the other fails. Data and marker in the same store, written in order,
  leave only one failure case: data without a marker, which means one repeated call.
- A BigQuery checkpoint read or update bills at least 10 MiB per query (measured in
  Phase 1: 9 jobs, 2.6 MB processed, 94 MB billed). 550 chunks would bill about 5 GB
  for bookkeeping.
- DuckDB in dev has no concurrent writers; the bucket has create-only semantics on both
  adapters already (`if_generation_match=0`, `open("xb")`).

## Consequences
Good: crash-safe by construction, free, tested by killing a run (`test_a_killed_run_resumes_where_it_stopped`).
Bad: delivery is at-least-once. A crash after the data and before the marker fetches that
chunk again; the duplicate lands under another `bronze_uri` and the fact keeps one row
per sensor-hour, so no number changes. Progress is not queryable in SQL: `gcloud storage ls`
on the prefix, or the `backfill finished` log line, shows it.

## Revisit
If a second consumer needs backfill progress in SQL, derive a table from the markers.
