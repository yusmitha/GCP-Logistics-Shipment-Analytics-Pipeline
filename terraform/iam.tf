# ----------------------------------------------------------------------------
# Least-privilege service account for Dataflow workers and Dataproc batches.
# Roles are granted on the specific bucket / dataset / subscription where
# possible instead of project-wide.
# ----------------------------------------------------------------------------
resource "google_service_account" "pipeline" {
  account_id   = "dataflow-runner"
  display_name = "Logistics pipeline runner (Dataflow + Dataproc)"
}

locals {
  pipeline_sa = "serviceAccount:${google_service_account.pipeline.email}"
}

resource "google_project_iam_member" "pipeline_project_roles" {
  for_each = toset([
    "roles/dataflow.worker",
    "roles/dataproc.worker",
    "roles/bigquery.jobUser",
    "roles/bigquery.readSessionUser", # Spark BigQuery connector (Storage Read API)
    "roles/artifactregistry.reader",  # Flex Template launcher pulls the image
    "roles/monitoring.metricWriter",
    "roles/logging.logWriter",
  ])
  project = var.project_id
  role    = each.value
  member  = local.pipeline_sa
}

resource "google_storage_bucket_iam_member" "pipeline_raw_reader" {
  bucket = google_storage_bucket.raw.name
  role   = "roles/storage.objectAdmin" # read + move to archive/
  member = local.pipeline_sa
}

resource "google_storage_bucket_iam_member" "pipeline_dataflow_bucket" {
  bucket = google_storage_bucket.dataflow.name
  role   = "roles/storage.objectAdmin"
  member = local.pipeline_sa
}

resource "google_bigquery_dataset_iam_member" "pipeline_editor" {
  for_each   = google_bigquery_dataset.datasets
  dataset_id = each.value.dataset_id
  role       = "roles/bigquery.dataEditor"
  member     = local.pipeline_sa
}

resource "google_pubsub_subscription_iam_member" "pipeline_subscriber" {
  subscription = google_pubsub_subscription.dataflow.id
  role         = "roles/pubsub.subscriber"
  member       = local.pipeline_sa
}

resource "google_pubsub_subscription_iam_member" "pipeline_viewer" {
  subscription = google_pubsub_subscription.dataflow.id
  role         = "roles/pubsub.viewer"
  member       = local.pipeline_sa
}

# ----------------------------------------------------------------------------
# Read-only service account for Power BI (BigQuery connector, key-less where possible).
# ----------------------------------------------------------------------------
resource "google_service_account" "bi_reader" {
  account_id   = "powerbi-reader"
  display_name = "Power BI read-only access to analytics"
}

resource "google_bigquery_dataset_iam_member" "bi_viewer" {
  for_each   = toset(["logistics_analytics", "logistics_curated"])
  dataset_id = google_bigquery_dataset.datasets[each.value].dataset_id
  role       = "roles/bigquery.dataViewer"
  member     = "serviceAccount:${google_service_account.bi_reader.email}"
}

resource "google_project_iam_member" "bi_job_user" {
  project = var.project_id
  role    = "roles/bigquery.jobUser"
  member  = "serviceAccount:${google_service_account.bi_reader.email}"
}

# ----------------------------------------------------------------------------
# GitHub Actions -> GCP without JSON keys (Workload Identity Federation).
# Created only when var.github_repository is set.
# ----------------------------------------------------------------------------
resource "google_iam_workload_identity_pool" "github" {
  count                     = var.github_repository == "" ? 0 : 1
  workload_identity_pool_id = "github-pool"
  display_name              = "GitHub Actions"
}

resource "google_iam_workload_identity_pool_provider" "github" {
  count                              = var.github_repository == "" ? 0 : 1
  workload_identity_pool_id          = google_iam_workload_identity_pool.github[0].workload_identity_pool_id
  workload_identity_pool_provider_id = "github-provider"
  display_name                       = "GitHub OIDC"
  attribute_mapping = {
    "google.subject"       = "assertion.sub"
    "attribute.repository" = "assertion.repository"
    "attribute.ref"        = "assertion.ref"
  }
  attribute_condition = "assertion.repository == \"${var.github_repository}\""
  oidc { issuer_uri = "https://token.actions.githubusercontent.com" }
}

resource "google_service_account" "deployer" {
  count        = var.github_repository == "" ? 0 : 1
  account_id   = "github-deployer"
  display_name = "CI/CD deployer for Flex Templates"
}

resource "google_service_account_iam_member" "deployer_wif" {
  count              = var.github_repository == "" ? 0 : 1
  service_account_id = google_service_account.deployer[0].name
  role               = "roles/iam.workloadIdentityUser"
  member             = "principalSet://iam.googleapis.com/${google_iam_workload_identity_pool.github[0].name}/attribute.repository/${var.github_repository}"
}

resource "google_project_iam_member" "deployer_roles" {
  for_each = var.github_repository == "" ? toset([]) : toset([
    "roles/cloudbuild.builds.editor",
    "roles/artifactregistry.writer",
    "roles/storage.objectAdmin",
    "roles/serviceusage.serviceUsageConsumer",
    "roles/logging.viewer",         # stream Cloud Build logs to the Actions console
    "roles/iam.serviceAccountUser", # run builds as the Cloud Build service account
  ])
  project = var.project_id
  role    = each.value
  member  = "serviceAccount:${google_service_account.deployer[0].email}"
}
