output "bronze_root" {
  value = "gs://${google_storage_bucket.bronze.name}/bronze"
  description = "Value for AIRLEDGER_BRONZE_ROOT in deploy/pipeline.env.yaml"
}

output "registry" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}
