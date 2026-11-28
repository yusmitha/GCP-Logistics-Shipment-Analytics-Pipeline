terraform {
  required_version = ">= 1.6"

  required_providers {
    google = {
      source  = "hashicorp/google"
      version = "~> 6.0"
    }
  }

  # For a team setup, keep state in GCS instead of on your laptop:
  # backend "gcs" {
  #   bucket = "YOUR_PROJECT-tfstate"
  #   prefix = "logistics-pipeline"
  # }
}

provider "google" {
  project = var.project_id
  region  = var.region

  # Needed for the Billing Budgets API when authenticating with user credentials.
  user_project_override = true
  billing_project       = var.project_id
}
