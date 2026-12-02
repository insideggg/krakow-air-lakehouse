output "bronze_root" {
  value = "gs://${google_storage_bucket.bronze.name}/bronze"
  description = "Value for AIRLEDGER_BRONZE_ROOT in deploy/pipeline.env.yaml"
}

output "registry" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.images.repository_id}"
}

# The three values the GitHub workflow needs. Isn't a secret
output "wif_provider" {
  value = google_iam_workload_identity_pool_provider.github.name
}

output "ci_service_account" {
  value = google_service_account.ci.email
}

output "deployer_service_account" {
  value = google_service_account.deployer.email
}
