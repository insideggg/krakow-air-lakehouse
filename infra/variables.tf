variable "project_id" {
  type = string
  description = "GCP project"
}

variable "region" {
  type = string
  default = "europe-central2"
  description = "One region for the bucket, the database and Cloud Run"
}

variable "pipeline_schedule" {
  type = string
  default = "15 * * * *"
  description = "Cron, UTC. Has been set according to probe #6: just after an hour usually appears."
}
