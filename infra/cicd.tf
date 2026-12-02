# CI and CD without a single key file: GitHub Actions trades its own short-lived OIDC
# token for a Google access token (Workload Identity Federation). Nothing to leak,
# nothing to rotate. Two identities, because the two jobs need different powers:
#
#   airledger-ci        any workflow run of this repo; may only touch the *_ci datasets: air_raw_ci, air_gold_ci.
#   airledger-deployer  only runs on refs/heads/main; may push images and roll out Cloud Run.

data "google_project" "this" {}

resource "google_iam_workload_identity_pool" "github" {
  workload_identity_pool_id = "github"
  display_name = "GitHub Actions"
  depends_on = [google_project_service.apis]
}

resource "google_iam_workload_identity_pool_provider" "github" {
  workload_identity_pool_id          = google_iam_workload_identity_pool.github.workload_identity_pool_id
  workload_identity_pool_provider_id = "github-actions"
  display_name                       = "GitHub Actions OIDC"

  attribute_mapping = {
    "google.subject" = "assertion.sub"
    "attribute.repository" = "assertion.repository"
    # One attribute that names repository AND branch, so a binding can require both
    "attribute.repo_ref" = "assertion.repository + '@' + assertion.ref"
  }
  # Tokens from any other repository are refused before any binding is looked at
  attribute_condition = "assertion.repository == '${var.github_repository}'"

  oidc {
    issuer_uri = "https://token.actions.githubusercontent.com"
  }
}

locals {
  pool = "principalSet://iam.googleapis.com/projects/${data.google_project.this.number}/locations/global/workloadIdentityPools/${google_iam_workload_identity_pool.github.workload_identity_pool_id}"
}

# --- CI: real BigQuery, throwaway datasets

resource "google_service_account" "ci" {
  account_id = "airledger-ci"
  display_name = "Air Ledger CI (integration tests)"
}

resource "google_service_account_iam_member" "ci_wif" {
  member             = "${local.pool}/attribute.repository/${var.github_repository}"
  role               = "roles/iam.workloadIdentityUser"
  service_account_id = google_service_account.ci.name
}

resource "google_bigquery_dataset" "ci" {
  for_each = toset(["air_raw_ci", "air_gold_ci"])
  dataset_id = each.value
  location = var.region
  # Every table CI creates is gone a day later: CI can never grow a bill
  default_table_expiration_ms = 86400000
  delete_contents_on_destroy = true
  description = "CI only. Tables expire after one day"
}

resource "google_bigquery_dataset_iam_member" "ci_editor" {
  for_each = google_bigquery_dataset.ci
  dataset_id = each.value.dataset_id
  member     = google_service_account.ci.member
  role       = "roles/bigquery.dataEditor"
}

resource "google_project_iam_member" "ci_bq_jobs" {
  member  = google_service_account.ci.member
  project = var.project_id
  role    = "roles/bigquery.jobUser"
}

# --- CD: push images, roll out the jobs and app

resource "google_service_account" "deployer" {
  account_id = "airledger-deployer"
  display_name = "Air Ledger deployer (main branch only)"
}

resource "google_service_account_iam_member" "deployer_wif" {
  member             = "${local.pool}/attribute.repo_ref/${var.github_repository}@refs/heads/main"
  role               = "roles/iam.workloadIdentityUser"
  service_account_id = google_service_account.deployer.name
}

resource "google_artifact_registry_repository_iam_member" "deployer_push" {
  location = google_artifact_registry_repository.images.location
  member     = google_service_account.deployer.member
  repository = google_artifact_registry_repository.images.name
  role       = "roles/artifactregistry.writer"
}

# Create revisions and run jobs. Not run.admin: the deployer cannot change who may
# call the app, so a bad commit cannot make a private service public or the reverse
resource "google_project_iam_member" "deployer_run" {
  member  = google_service_account.deployer.member
  project = var.project_id
  role    = "roles/run.developer"
}

# A revision runs as the pipeline or app identity; attaching one needs actAs on it
resource "google_service_account_iam_member" "deployer_acts_as" {
  for_each = {
    pipeline = google_service_account.pipeline.name
    app = google_service_account.app.name
  }
  member             = google_service_account.deployer.member
  role               = "roles/iam.serviceAccountUser"
  service_account_id = each.value
}
