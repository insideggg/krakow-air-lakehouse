# ADR-006: CI reaches BigQuery and deploys main, through Workload Identity Federation

Status: accepted, Phase 2 (moved forward from Phase 4; supersedes the timing in D8).

## Context
Phase 1 deployed by hand (`make deploy`) and CI could not reach GCP, so BigQuery SQL first
ran in production. Two of the Phase 1 deploy bugs (a Dockerfile variable typo, `jobs deploy`
used for a service) were human-path bugs that a repeatable deploy would not repeat.
Phase 2 changes the fact SQL, the landing schema and the time logic: dialect drift between
DuckDB and BigQuery (the ADR-001 risk) becomes likely.

## Decision
- GitHub Actions gets Google credentials by Workload Identity Federation: GitHub's OIDC token
  is exchanged for a short-lived access token. No key file exists.
- Two identities. `airledger-ci` (any run of this repository) may only use the `*_ci`
  datasets, whose tables expire after a day. `airledger-deployer` (only `refs/heads/main`)
  may push images and create Cloud Run revisions, not change who may call them.
- A `bigquery` job runs `tests/test_bigquery_integration.py` on every PR from this repo.
- Every merge to `main` runs `deploy/deploy.sh <sha>`: build, push, deploy, smoke test
  (one real pipeline execution and the app health check), roll back on failure.
- `make deploy` calls the same script and refuses to run with uncommitted changes. It is
  the break-glass path, not the normal one.

## Consequences
Good: the SQL that reaches production has run on BigQuery first; the deploy is the same
every time and names a commit; no secret to leak or rotate.
Bad: about one extra day in Phase 2; each PR bills ~12 BigQuery jobs (10 MiB minimum each,
~120 MB, inside the 20 GiB daily quota); the smoke test runs the real pipeline, which is
safe only because every step is idempotent.

## Revisit
When the app has more than one environment, add a staging project and promote by digest.
