# ADR-010: Airflow orchestrates locally; the hosted demo keeps Cloud Scheduler + Cloud Run Jobs

Status: accepted, 16 Dec 2026.

## Context

Phase 4 asks for an orchestrator that runs by data interval, backfills from the CLI, retries,
and alerts. The hosted pipeline already runs on two Cloud Scheduler jobs that start two Cloud
Run jobs (`airledger-pipeline` hourly, `airledger-archival` daily). Budget: the whole project
runs on a student budget with a cost cap. One DuckDB file locally, BigQuery hosted.

Options:

| Option | Monthly cost | What it gives | What it costs us |
| :--- | :--- | :--- | :--- |
| A. Cloud Composer 3 (managed Airflow) | $0.06 per DCU-hour; Google's own example runs 12 DCU, so ~$0.72/h, ~$520 per 30 days always on | The real thing, hosted | Larger than the rest of the project together, every month |
| B. Airflow on a small VM | one e2-small plus disk, ~$15-20 | Hosted Airflow | We run, patch and secure a web UI on the internet |
| C. Airflow locally (docker-compose); hosted stays on Cloud Scheduler | $0 (2 Scheduler jobs, inside the 3 free per billing account) | Data intervals, backfills, retries, callbacks, a UI to screenshot | Two schedulers to explain; Airflow is not "in production" |
| D. Dagster (OSS, locally) | $0 | Software-defined assets map 1:1 to dbt models; partitions + backfills built in; I have used it | Kraków DE offers ask for Airflow (B06 "why"); the interview story is weaker on the tool they run |

## Decision

Option C. Against D: Dagster's asset model is arguably the better fit for a dbt project (each
model is an asset with its own partitions), but the job market this project serves runs Airflow,
and the data-interval and backfill semantics are the same lesson in either tool. The thin-DAG rule
keeps the switch cheap: the orchestrator only calls `airledger <command> --date D`.

- `orchestration/` holds two DAGs, `airledger_daily` and `airledger_hourly`, Airflow 3.4.1,
  LocalExecutor, Postgres metadata DB. They are **thin**: every task runs one `airledger`
  CLI command, the same entrypoint the Cloud Run jobs run. No business logic in DAG files.
- Both orchestrators call the same commands with the same contract: `recheck --date D`,
  `quality --date D`. A day D is a UTC day. Re-running D is safe in either (markers + create-only
  bronze + at-most-once landing).
- Airflow runs in its own Python environment (image: Airflow's env + `/opt/airledger/.venv`;
  tests: `.venv-airflow`). uv.lock never contains Airflow.
- Alerts from both land in the same table, `air_raw.pipeline_alerts`, through bronze:
  Airflow via `on_failure_callback`, Cloud Run via `AIRLEDGER_ALERT_ON_FAILURE=true` in `main()`.

## Consequences

- The 7-day backfill, the retry/alert path and the drill are proven on Airflow locally
  (Guideline 04 §§8-9 measured them on Airflow 3.4.1). The hosted demo gets the same commands,
  so the same tables, but not Airflow's UI or backfill command. Hosted backfill of day D is
  `gcloud run jobs execute airledger-archival --args archival,--date,D,--no-backfill`.
- Hosted has no independent freshness check: a Cloud Run job that never starts raises nothing.
  Phase 5's data-health tab computes freshness at read time (`max(fetched_at)` vs now), which
  closes that gap for the demo. Debt ledger.
- Interview line: "Composer would cost more per month than everything else together; I kept
  the orchestration contract identical, so moving to Composer is a deploy, not a rewrite."

## Revisit

If the project gets a second consumer or a team, or Composer's smallest environment drops
under ~$50 a month: move the same DAGs to Composer and delete the two Scheduler jobs.
