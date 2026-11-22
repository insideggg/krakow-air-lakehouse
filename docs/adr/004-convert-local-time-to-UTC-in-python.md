# ADR-004: Convert local time to UTC in Python, not in the warehouse

Status: accepted, 2026-11-22. Implementation: Phase 2.

## Context
Measured on 2026-11-22 (docs/benchmarks.md): for the repeated hour on 25 Oct,
DuckDB picks the second occurrence and BigQuery the first. Same input, different
facts in dev and prod. Both lose one of the two real hours.
Archival data for 25 Oct 2026 (sensor 2750) is in fixed CET: 11 labels map to 11 distinct UTC hours; both occurrences of 02:00 are present (30.9 at 00:00 UTC, 32.7 at 01:00 UTC)

## Decision
The load step converts measured_at_local to measured_at_utc with zoneinfo,
using a rule chosen by source_endpoint (current: Europe/Warsaw; archival: fixed +01:00).
Ambiguous wall times are flagged and later replaced by the archival value.
The local_to_utc macro is removed.

## Consequences
Good: one tested conversion; engines agree by construction; ADR-001's dialect risk is gone.
Bad: landing schema changes; conversion is outside dbt lineage (mitigated by bronze_uri).

## Revisit
If GIOŚ starts publishing an offset in the timestamp.
