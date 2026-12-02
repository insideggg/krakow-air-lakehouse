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
  default = "35 * * * *"
  description = "Cron, UTC. Has been set according to probe #6: 25 of 29 sensors publish within 12 min; :35 also catches most late PM10."
}

variable "archival_schedule" {
  type = string
  default = "10 2 * * *"
  description = "Cron, UTC. Daily metadata, archival re-check and backfill slice (about 55 min)."
}

variable "github_repository" {
  type = string
  default = "insideggg/krakow-air-lakehouse"
  description = "owner/name. Only this repository's workflow can get Google credentials."
}
