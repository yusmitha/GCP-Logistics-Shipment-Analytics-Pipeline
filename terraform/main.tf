locals {
  labels = {
    project     = "logistics-pipeline"
    environment = var.environment
    managed_by  = "terraform"
  }
  schema_dir = "${path.module}/../pipelines/schemas"
}

# ----------------------------------------------------------------------------
# APIs
# ----------------------------------------------------------------------------
resource "google_project_service" "apis" {
  for_each = toset([
    "storage.googleapis.com",
    "bigquery.googleapis.com",
    "pubsub.googleapis.com",
    "dataflow.googleapis.com",
    "dataproc.googleapis.com",
    "artifactregistry.googleapis.com",
    "cloudbuild.googleapis.com",
    "monitoring.googleapis.com",
    "logging.googleapis.com",
    "secretmanager.googleapis.com",
    "iam.googleapis.com",
    "iamcredentials.googleapis.com",
    "billingbudgets.googleapis.com",
  ])
  service            = each.value
  disable_on_destroy = false
}

# ----------------------------------------------------------------------------
# Cloud Storage
# ----------------------------------------------------------------------------
resource "google_storage_bucket" "raw" {
  name                        = "${var.project_id}-raw"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true # portfolio project: lets `terraform destroy` clean up
  labels                      = local.labels

  versioning { enabled = true }

  # Raw files are rarely read after loading: move to cheaper storage, then delete.
  lifecycle_rule {
    condition { age = 30 }
    action {
      type          = "SetStorageClass"
      storage_class = "NEARLINE"
    }
  }
  lifecycle_rule {
    condition { age = 365 }
    action { type = "Delete" }
  }
  lifecycle_rule {
    condition {
      num_newer_versions = 3
      with_state         = "ARCHIVED"
    }
    action { type = "Delete" }
  }

  depends_on = [google_project_service.apis]
}

resource "google_storage_bucket" "dataflow" {
  name                        = "${var.project_id}-dataflow"
  location                    = var.region
  uniform_bucket_level_access = true
  public_access_prevention    = "enforced"
  force_destroy               = true
  labels                      = local.labels

  # temp/ and staging/ files are only needed while jobs run.
  lifecycle_rule {
    condition {
      age            = 7
      matches_prefix = ["temp/", "staging/"]
    }
    action { type = "Delete" }
  }

  depends_on = [google_project_service.apis]
}

resource "google_artifact_registry_repository" "dataflow" {
  location      = var.region
  repository_id = "dataflow"
  format        = "DOCKER"
  description   = "Flex Template launcher images"
  labels        = local.labels

  cleanup_policies {
    id     = "keep-latest-5"
    action = "KEEP"
    most_recent_versions { keep_count = 5 }
  }

  depends_on = [google_project_service.apis]
}