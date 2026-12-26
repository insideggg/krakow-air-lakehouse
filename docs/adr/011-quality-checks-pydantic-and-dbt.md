# ADR-011: Data quality with pydantic at the bronze boundary and dbt after it, not Great Expectations

Status: accepted, 16 Dec 2026.

## Context
The playbook suggests "dbt tests, Great Expectations at the bronze boundary". By Phase 4 the
bronze boundary already has a contract: pydantic models in `contracts.py` validate every API
page before anything is written (wrong keys, wrong types, empty metadata page all fail loudly,
tests in `test_contracts.py`, `test_metadata.py`). After landing, dbt tests check grain,
nulls, referential integrity and the 48-hour completeness window.

What Phase 4 still needed: (1) plausibility rules per pollutant, (2) a place where bad values
go instead of the fact, (3) a per-sensor, per-day completeness number, (4) alerts.

## Decision
- **No Great Expectations.** It would be a third way to say "this column is not null" next to
  pydantic and dbt: a second dependency tree, its own config, its own docs site, and a context
  object to learn, for checks we already express in two places.
- **Plausibility rules are data:** a `max_plausible_ug_m3` column on the `pollutants` seed;
  negative values are impossible for every pollutant. Changing a threshold is a CSV diff with a
  review, not a code change.
- **Quarantine, don't delete:** `int_measurement_checks` labels each landed row
  (`negative`, `above_plausible_max`, or null). The fact reads only unlabelled rows, so an older
  valid fetch of the same hour wins over a newer impossible one. Labelled rows are kept, grouped,
  in `mart_measurement_quarantine`. A null value is not a fault: it is a missing value, and
  completeness counts it.
- **Completeness is a mart:** `mart_sensor_completeness_daily` (hours present, hours with a
  value, hours quarantined, meets the 18-of-24 rule), from each sensor's first day to the newest
  day in the fact. No `now()` inside, so it is deterministic and backfill-safe.
- **Page on symptoms, ticket the rest:** page = landing older than the 2 h SLO (dbt source
  freshness, error after 2 h) or a whole day with no data. Ticket = a failed task or job,
  a sensor-day under 18 hours, quarantined values. `airledger quality --date D` raises the
  tickets for day D; at-most-once per (source, check, subject, window).

## Consequences
- One less framework to install, pin and explain; every check is in a test file or a model
  a reviewer already reads.
- What GE would give that we do not have: profiling-based expectations and a rendered "data
  docs" report. The Phase 5 data-health tab covers the report for our size.
- **Thresholds are a guess until calibrated on real landing.** Guideline 04 §0 has the query;
  the seed values are deliberately generous (PM10 2000 µg/m³ is 40× the EU daily limit of 50),
  so they catch sensor faults (9999, -3), not real smog episodes.
- Deploying the new seed column needs a full refresh (seeds with a changed column set fail to
  load; measured on a Phase 3 warehouse). Runbook "After deploying Phase 4".

## Revisit
If sources multiply (a second API, user uploads) or non-engineers need to author checks,
reconsider a checks framework (GE, Soda) at the bronze boundary.
