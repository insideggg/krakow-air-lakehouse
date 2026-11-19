# Evidence scorecard

Scored 0 / 1 / 2 per row. Target: plan ≥ 14 at Phase 0, ≥ 16 at launch.

- **Phase 0 plan** = the score expected at launch if the plan is executed. A 2 needs evidence a reviewer can click.
- **Launch** = filled at Phase 6 from what actually exists.
- Evidence marked *planned* does not exist yet.

| # | Criterion | Phase 0 plan | Launch | Evidence (what a reviewer clicks) | What earns the 2 |
| --- | --- | --- | --- | --- | --- |
| 1 | Real problem and user | 2 | | README "Project purpose"; design.md §1 (user, decision, question) and §2 (product SLO < 60 s) | Named user, decision, success measure |
| 2 | Hard to copy | 2 | | api-probe.md: two clocks (Q4), end-of-hour labels (Q5), 4 sensors that publish an hour late (Q6), unenforced rate limit (Q9), metadata gaps (Q10); DST fixture; *planned:* measured correction rate (Phase 2) | Live API, corrections, clock trap |
| 3 | Job evidence | 2 | | *planned:* SQL + dbt models, Airflow DAG, BigQuery + Terraform, all in one repo; ADR-001 | ≥ 2 requirements of a target offer |
| 4 | Usable demo | 2 | | *planned:* hosted Streamlit URL (Phase 5) | Non-engineer answers in < 60 s |
| 5 | Measured results | 1 | | Phase 0 preview below; *planned:* `scripts/compare_baseline.py` output | Your system vs a baseline, by script |
| 6 | Production signals | 2 | | CI on every PR (green on PR #1); pre-commit with gitleaks; *planned:* Terraform, data-health tab, one alert | Tests, CI, deploy, monitoring visible |
| 7 | Ownership | 2 | | design.md, ADR-001, PR history, probe scripts with raw evidence | You can defend and change any file |
| 8 | Honesty | 2 | | design.md §9 failure modes, §11 open questions; limitations below | Limitations and failure analysis written |
| 9 | 30-second README | 2 | | *planned:* README first screen (Phase 6) | Problem → approach → result before install |
| 10 | Safe to be public | 2 | | design.md §10: `maximum_bytes_billed`, query quota, €5 budget alert, cached marts, attribution line, self-enforced 2 / min limiter, no secrets (gitleaks) | Rate limits, cost caps, source named |
| | **Total** | **19 / 20** | | | |

**Why row 5 is 1, not 2.** Corrections are the strongest "wrong data" story, and in the first 3 hours there were none (0 in 1,827 readings). The baseline gap may come mostly from late fills and duplicates, which is a weaker headline. Re-score after Phase 2 has measured weeks of corrections.

**Condition on row 7.** It is a 2 only if you can defend every line. Rewrite ADR-001 "Decision" and design.md §9 in your own words before the Phase 0 review.

## Baseline for row 5

The naive pipeline: append the current endpoint hourly, no re-pull, no time-zone handling, no dedup.
At launch a script reports, over the same weeks of bronze, how many readings each version holds:

- wrong (value later corrected by GIOŚ, or null later filled),
- duplicated (same hour twice),
- missing (hour expected, absent),
- misplaced in time (wrong UTC hour).

**Phase 0 preview (3 collector runs, 2026-11-15, not yet a result):**

- *Duplicated:* each hour stays in the window 48–72 h, so appending every run stores each reading **≈ 60 times**.
- *Wrong (late fill):* in all 3 runs the 4 late PM10 sensors were `null` on the newest hour and filled one run later. A pipeline that keeps the first value it sees would hold up to 4 × 24 = **96 of 696 readings a day (≈ 14 %)** as missing although GIOŚ published them.
- *Misplaced:* none in winter (local = UTC+01:00); 1 hour per sensor on each clock-change night.

Headline at launch (from `compare_baseline.py`): "the naive pipeline holds X % of readings wrong, duplicated or missing; Air Ledger holds 0".

## Known limitations (README draft)

- GIOŚ data is unverified in real time; recent values can still change.
- Four PM10 stations publish about an hour after the others; their newest hour shows as missing until then.
- One station (ul. Półłanki) has no entry in GIOŚ metadata, so its opening date and type are unknown.
- The archival rate limit (2 / min) is not enforced by the server; Air Ledger keeps it in its own code.
- The live path has not crossed a clock change yet; the first is 28 March 2027.
- The data is small; the techniques are sized for more than this project needs, by choice.
