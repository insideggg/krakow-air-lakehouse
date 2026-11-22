# Project Runbook

## Cost & Quota Guardrails (Out-of-Band / Non-Terraform)

These cost and usage guardrails are configured manually outside of Terraform and must be verified whenever a new GCP project or billing account is provisioned.

### 1. Monthly Billing Budget
- **Scope:** Billing Account
- **Budget Name:** `monthly-5-usd-cap`
- **Amount:** `$5.00` / month
- **Alert Thresholds:**
  - `50%` (€2.50) — Actual spend
  - `90%` (€4.50) — Actual spend
  - `100%` (€5.00) — Actual spend
- **Notification Channels:** Billing Admins and Billing Account Users (default email alerts)

### 2. BigQuery Daily Query Processing Cap
- **Service:** BigQuery API (`bigquery.googleapis.com`)
- **Quota Metric:** `Query usage per day` (`bigquery.googleapis.com/quota/query/usage`)
- **Limit:** `20 GiB` per day (`20,480 MiB` in console/API) per project
- **Cost-Safety Rationale:**
  $$\text{20 GiB/day} \times \text{31 days} = \text{620 GiB/month}$$
  Because Google Cloud includes **1 TiB (1,024 GiB)** of free on-demand query processing per month, capping daily usage at 20 GiB makes incurring a BigQuery query bill mathematically impossible.
- **Expected Failure Mode When Hit:** Queries fail immediately with `quotaExceeded` (`403`) until the daily quota resets at midnight Pacific Time.

---

## Manual Verification & Recovery Procedures

### Checking Active Quotas & Spend
- **Console:** Navigate to **IAM & Admin → Quotas & System Limits**, filter by `Service: BigQuery API` and `Query usage per day`, and confirm the effective limit reads `20,480 MiB` (or `20 GiB`).
- **CLI:**
  ```bash
  gcloud alpha services quota list \
    --service=bigquery.googleapis.com \
    --consumer="projects/<PROJECT_ID>" \
    --filter="metric:[bigquery.googleapis.com/quota/query/usage](https://bigquery.googleapis.com/quota/query/usage)"
