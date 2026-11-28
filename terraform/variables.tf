variable "project_id" {
  description = "GCP project ID (e.g. logistics-shipment-analytics-123)"
  type        = string
}

variable "region" {
  description = "Region for Dataflow, Dataproc, Artifact Registry and buckets"
  type        = string
  default     = "us-central1"
}

variable "bq_location" {
  description = "BigQuery dataset location"
  type        = string
  default     = "US"
}

variable "environment" {
  description = "Label applied to every resource"
  type        = string
  default     = "dev"
}

variable "alert_email" {
  description = "Email for Cloud Monitoring alerts. Leave empty to skip notification channel."
  type        = string
  default     = ""
}

variable "billing_account_id" {
  description = "Billing account ID (XXXXXX-XXXXXX-XXXXXX) for a budget alert. Leave empty to skip."
  type        = string
  default     = ""
}

variable "monthly_budget_usd" {
  description = "Budget alert threshold. Alerts only — it does NOT stop spending."
  type        = number
  default     = 25
}

variable "github_repository" {
  description = "owner/repo allowed to deploy via Workload Identity Federation. Leave empty to skip."
  type        = string
  default     = ""
}
