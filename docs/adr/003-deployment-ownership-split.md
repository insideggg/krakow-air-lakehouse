# ADR-003: Split Infrastructure, Deployment, and Schema Ownership

**Status:** Accepted  
**Date:** 2026-11-21

## Context
Deploying a data platform involves managing resources that change at vastly different speeds: foundational cloud infrastructure (buckets, IAM, datasets), application runtime revisions (container images), and data warehouse schemas (landing and transformed tables). Managing all of these in a single tool like Terraform forces every application commit through an infrastructure apply cycle and creates state drift whenever a developer deploys manually via CLI.

## Decision
We divide resource ownership across four layers based on rate of change:

1. **Terraform (`infra/`):** Owns foundational, slow-changing infrastructure—GCS buckets, BigQuery datasets (`air_raw`, `air_gold`), service accounts, IAM bindings, Artifact Registry, and the Cloud Scheduler trigger.
2. **`make deploy` (`Makefile`):** Owns compute revisions—building Docker images tagged with the short Git SHA, pushing to Artifact Registry, and deploying revisions to Cloud Run (`airledger-pipeline` job and `airledger-app` service) via `gcloud`.
3. **Ingestion Loader (`src/`):** Owns the landing table schemas inside `air_raw`, updating them alongside the Python ingestion code.
4. **dbt (`transform/`):** Owns the analytical tables and views inside `air_gold`, updating them alongside the SQL models.

## Consequences
* **Positive:** Application deployments (`make deploy`) are fast, require no Terraform state locks, and cannot accidentally alter IAM or storage configurations.
* **Positive:** Manual `gcloud` deployments during debugging do not cause Terraform state drift.
* **Negative (Coupling):** Because Terraform does not manage the `airledger-pipeline` Cloud Run Job resource, Cloud Scheduler cannot reference it via a Terraform resource attribute. The job name `airledger-pipeline` is duplicated in `infra/main.tf` and `Makefile` and must be kept in sync manually.
