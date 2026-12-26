# ADR-008: Station history (SCD2) is derived from landed snapshots, not kept by a dbt snapshot

Status: accepted, 7 Dec 2026.

## Context
GIOŚ publishes station metadata as a current-state list: name, codes, type, address,
coordinates, opening and closing dates. It keeps no history. A renamed station or a moved
address simply reads differently tomorrow. Facts from the backfill (from 2025-12-01) and
every daily PM10 mean must join the station **as it was on that day**.

The archival job snapshots both metadata lists into bronze every night (since Phase 2), and
Phase 3 loads every snapshot, append-only, into `air_raw.gios_station_snapshots`.

## Options
1. **dbt snapshot** (`strategy: check`) over the newest snapshot. The textbook answer.
   It records a change only while it runs, and its table is the only copy of the history:
   drop it, or run it on a fresh dataset (CI, a replay, the DuckDB dev file), and the
   history is gone. A missed night is a lost change forever. It also breaks the property
   every other table has: rebuilding from bronze gives the same answer (ADR-005).
2. **Versions computed from all landed snapshots** (`int_station_versions`): gaps and
   islands over one row per station per day, with `IS DISTINCT FROM` on each tracked
   column. Stateless: a pure function of landing.

## Decision
Option 2. Validity is `[valid_from, valid_to)` in dates. The first version starts at
1900-01-01 (we have no older metadata, and 2025 facts must join something); the current
version ends at 9999-12-31. When a station changes twice in one day, the last snapshot of
the day wins. Stations seen in the data but missing from metadata get one inferred row
(version 0, `is_inferred`), so an inner as-of join never drops their facts.

## Consequences
- Replaying bronze rebuilds the dimension exactly; CI builds it from fixtures.
- History starts with our first snapshot (Phase 2, Nov 2026). Earlier changes are invisible:
  the 2025 backfill joins the first version we saw. Stated in the docs, not hidden.
- Every daily build scans all station snapshots: ~60 stations x 365 days = ~22k rows a year,
  a few MB. Cheap until the station list is national (~1,000 stations, still < 0.5 M rows/yr).
- A station deleted from metadata keeps `is_current = true` forever (we see absence, not a
  closure). `closed_on` is the honest signal; a "missing for N days" flag is a debt.
- Tested by `test_station_versions_are_scd2_with_the_last_snapshot_of_each_day`, the
  `assert_station_versions_do_not_overlap` data test, and two mutants (§ mutation table).

## Revisit
If snapshots become too large to rescan daily (national scale plus many attributes):
make `int_station_versions` incremental over new snapshot days only, still from landing.
