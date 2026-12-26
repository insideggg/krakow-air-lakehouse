# Debt ledger (after Phase 3)

| Deliberately thin now | Why it is safe for now | Closed in |
|---|---|---|
| Fact not partitioned or clustered on BigQuery; MERGE reads the whole fact | Fact ~250k rows/year for 29 sensors: tens of MB per run (ADR-009) | Before Małopolska is hosted |
| Source tests on landing scan whole columns in the daily build | One build a day; the biggest column (bronze_uri) is ~1.4 GB after a year | Phase 4 (`where:` on recent partitions) |
| Station deleted from metadata stays current forever | `closed_on` is published; Kraków list is stable | Phase 4 ("missing N days" flag) |
| Station history only from our first snapshot (Nov 2026) | 2025 facts join the first version seen; documented in ADR-008 | Never (GIOŚ keeps no history) |
| Completeness test warns, nobody is paged | You read the daily build log | Phase 4 (alert) |
| Docs site built on DuckDB types, not BigQuery types | Lineage and descriptions are engine-independent | After launch, if it matters |
| No value-range checks, no quarantine | Raw values shown with a "not verified" notice | Phase 4 |
| No Airflow | Two Cloud Run jobs call the same entrypoint | Phase 4 |
| Images deployed by tag, not digest; one environment | Tags are commit SHAs and never reused | After launch |
| Current-endpoint labelling on DST nights not yet observed | Flagged rows lose to archival rows by rule | 28 Mar 2027 (first evidence) |
| Metadata contract aliases and list keys not checked against a live body by a session | `check_metadata_keys.py` on your probe files is the Phase 3 entry gate | Phase 3 day 1 |

# Debt ledger (after Phase 4)

| Deliberately thin now | Why it is safe for now | Closed in |
|---|---|---|
| Fact not partitioned or clustered on BigQuery; MERGE reads the whole fact | Fact ~250k rows/year for 29 sensors: tens of MB per run (ADR-009) | Before Małopolska is hosted |
| Source tests on landing scan whole columns in the daily build | One build a day; the biggest column (bronze_uri) is ~1.4 GB after a year | Moved to Phase 5 (cut for time in Phase 4) |
| Station deleted from metadata stays current forever | `closed_on` is published; Kraków list is stable | Moved to Phase 5 (data-health tab) |
| Station history only from our first snapshot (Nov 2026) | 2025 facts join the first version seen; documented in ADR-008 | Never (GIOŚ keeps no history) |
| ~~Completeness test warns, nobody is paged~~ | Closed: `quality --date D` tickets, freshness pages (ADR-011) | Phase 4 ✓ |
| Docs site built on DuckDB types, not BigQuery types | Lineage and descriptions are engine-independent | After launch, if it matters |
| ~~No value-range checks, no quarantine~~ | Closed: seed thresholds + `mart_measurement_quarantine` | Phase 4 ✓ |
| ~~No Airflow~~ | Closed locally: two thin DAGs, same CLI (ADR-010) | Phase 4 ✓ |
| Images deployed by tag, not digest; one environment | Tags are commit SHAs and never reused | After launch |
| Current-endpoint labelling on DST nights not yet observed | Flagged rows lose to archival rows by rule | 28 Mar 2027 (first evidence) |
| Metadata contract aliases and list keys not checked against a live body by a session | `check_metadata_keys.py` on your probe files is the Phase 3 entry gate | Phase 3 day 1 |
| Hosted demo has no independent freshness page (a job that never starts raises nothing) | Local Airflow pages; Cloud Run failures ticket | Phase 5 (freshness computed at read time in the data-health tab) |
| Plausibility thresholds not calibrated on real landing | Generous on purpose: catch 9999/-3, not smog | Phase 4 day 1 (Guideline 04 §0.3 query) |
| `int_measurement_checks` is a view over all of landing; BigQuery partition pruning through it not measured | The fact's incremental filter sits on top of the view; DuckDB plans it | Phase 4 day 2 (dry-run bytes, Guideline 04 §10.4) |
| Airflow image and compose stack built and run only on your machine | DAGs verified on Airflow 3.4.1 natively, same code path | Phase 4 day 1 (`make airflow-up`) |
| Airflow metadata DB and logs live in local Docker volumes | Local tool, nothing to lose but run history | Never (if hosted: Composer, ADR-010) |
