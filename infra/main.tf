# Terraform owns what changes monthly: storage, datasets, identities, the schedule.
# `make deploy`, deploy/deploy.sh owns what changes per commit: the job and the service revisions

locals {
  apis = [
    "artifactregistry.googleapis.com",
    "bigquery.googleapis.com",
    "cloudscheduler.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "run.googleapis.com",
    "sts.googleapis.com",
    "storage.googleapis.com",
  ]
  pipeline_job_name = "airledger-pipeline"
  archival_job_name = "airledger-archival"
}

resource "google_project_service" "apis" {
  for_each = toset(local.apis)
  service = each.value
  disable_on_destroy = false
}


# --- Bronze
resource "google_storage_bucket" "bronze" {
  location = var.region
  name     = "${var.project_id}-air-bronze"
  # disables object permissions; now permissions are prefix-based
  uniform_bucket_level_access = true
  public_access_prevention = "enforced"
  force_destroy = false

  versioning {
    enabled = true
  }
}


# --- Warehouse
resource "google_bigquery_dataset" "raw" {
  dataset_id = "air_raw"
  location = var.region
  description = "Append-only landing zone. Written by the pipeline only"
  delete_contents_on_destroy = false
}

resource "google_bigquery_dataset" "gold" {
  dataset_id = "air_gold"
  location = var.region
  description = "Tables the app reads. Built by dbt"
  delete_contents_on_destroy = false
}

# --- Identifies
resource "google_service_account" "pipeline" {
  account_id = "airledger-pipeline"
  display_name = "Air Ledger pipeline job"
}

resource "google_service_account" "app" {
  account_id = "airledger-app"
  display_name = "Air Ledger Streamlit app"
}

resource "google_service_account" "scheduler" {
  account_id = "airledger-scheduler"
  display_name = "Air Ledger scheduler"
}

# pipeline: may create and read bronze objects it has no delete permission
# and replacing an object needs delete, so bronze is immutable to the pipeline
resource "google_storage_bucket_iam_member" "pipeline_bronze_create" {
  bucket = google_storage_bucket.bronze.name
  member = google_service_account.pipeline.member
  role   = "roles/storage.objectCreator"
}

resource "google_storage_bucket_iam_member" "pipeline_bronze_read" {
  bucket = google_storage_bucket.bronze.name
  member = google_service_account.pipeline.member
  role   = "roles/storage.objectViewer"
}

resource "google_project_iam_member" "pipeline_bq_jobs" {
  member  = google_service_account.pipeline.member
  project = var.project_id
  role    = "roles/bigquery.jobUser"
}

resource "google_bigquery_dataset_iam_member" "pipeline_raw_editor" {
  dataset_id = google_bigquery_dataset.raw.dataset_id
  member     = google_service_account.pipeline.member
  role       = "roles/bigquery.dataEditor"
}

resource "google_bigquery_dataset_iam_member" "pipeline_gold_editor" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  member     = google_service_account.pipeline.member
  role       = "roles/bigquery.dataEditor"
}

# app: may run queries and read gold only
resource "google_project_iam_member" "app_bq_jobs" {
  member  = google_service_account.app.member
  project = var.project_id
  role    = "roles/bigquery.jobUser"
}

resource "google_bigquery_dataset_iam_member" "app_gold_viewer" {
  dataset_id = google_bigquery_dataset.gold.dataset_id
  member     = google_service_account.app.member
  role       = "roles/bigquery.dataViewer"
}

# scheduler: may start cloud run jobs
resource "google_project_iam_member" "scheduler_run_invoke" {
  member  = google_service_account.scheduler.member
  project = var.project_id
  role    = "roles/run.invoker"
}


# --- Images
resource "google_artifact_registry_repository" "images" {
  repository_id = "airledger"
  location      = var.region
  format        = "DOCKER"
  description   = "Pipeline and app images"

  cleanup_policies {
    id = "keep-three-newest"
    action = "KEEP"
    most_recent_versions {
      keep_count = 3
    }
  }

  cleanup_policies {
    id = "delete-older-than-a-week"
    action = "DELETE"
    condition {
      older_than = "604800s"
    }
  }

  depends_on = [google_project_service.apis]
}

# --- Scheduler
resource "google_cloud_scheduler_job" "pipeline_hourly" {
  name = "airledger-pipeline-hourly"
  region = var.region
  schedule = var.pipeline_schedule
  time_zone = "Etc/UTC"
  attempt_deadline = "180s"

  http_target {
    http_method = "POST"
    uri = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${local.pipeline_job_name}:run"

    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  depends_on = [google_project_service.apis]
}

resource "google_cloud_scheduler_job" "archival_daily" {
  name = "airledger-archival-daily"
  region = var.region
  schedule = var.archival_schedule
  time_zone = "Etc/UTC"
  attempt_deadline = "180s"

  http_target {
    http_method = "POST"
    uri = "https://run.googleapis.com/v2/projects/${var.project_id}/locations/${var.region}/jobs/${local.archival_job_name}:run"

    oauth_token {
      service_account_email = google_service_account.scheduler.email
    }
  }

  depends_on = [google_project_service.apis]
}
