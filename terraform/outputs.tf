output "raw_bucket" {
  value = google_storage_bucket.raw.name
}

output "dataflow_bucket" {
  value = google_storage_bucket.dataflow.name
}

output "pipeline_service_account" {
  value = google_service_account.pipeline.email
}

output "pubsub_topic" {
  value = google_pubsub_topic.shipment_events.name
}

output "pubsub_subscription" {
  value = google_pubsub_subscription.dataflow.id
}

output "artifact_registry_repo" {
  value = "${var.region}-docker.pkg.dev/${var.project_id}/${google_artifact_registry_repository.dataflow.repository_id}"
}

output "github_workload_identity_provider" {
  value = var.github_repository == "" ? null : google_iam_workload_identity_pool_provider.github[0].name
}

output "github_deployer_service_account" {
  value = var.github_repository == "" ? null : google_service_account.deployer[0].email
}
