resource "google_monitoring_notification_channel" "email" {
  count        = var.alert_email == "" ? 0 : 1
  display_name = "Pipeline alerts"
  type         = "email"
  labels       = { email_address = var.alert_email }
}

locals {
  channels = google_monitoring_notification_channel.email[*].id
}

# Any Dataflow job in the project ends in a failed state.
resource "google_monitoring_alert_policy" "dataflow_failed" {
  display_name          = "Dataflow job failed"
  combiner              = "OR"
  notification_channels = local.channels

  conditions {
    display_name = "dataflow job/is_failed"
    condition_threshold {
      filter          = "resource.type = \"dataflow_job\" AND metric.type = \"dataflow.googleapis.com/job/is_failed\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    content   = "A Dataflow job failed. Follow docs/runbook.md section 'Dataflow job failed'."
    mime_type = "text/markdown"
  }

  depends_on = [google_project_service.apis]
}

# Streaming freshness: events waiting too long in the subscription.
resource "google_monitoring_alert_policy" "pubsub_backlog" {
  display_name          = "Shipment events backlog > 5 min"
  combiner              = "OR"
  notification_channels = local.channels

  conditions {
    display_name = "oldest unacked message age"
    condition_threshold {
      filter          = "resource.type = \"pubsub_subscription\" AND resource.labels.subscription_id = \"${google_pubsub_subscription.dataflow.name}\" AND metric.type = \"pubsub.googleapis.com/subscription/oldest_unacked_message_age\""
      comparison      = "COMPARISON_GT"
      threshold_value = 300
      duration        = "300s"
      aggregations {
        alignment_period   = "60s"
        per_series_aligner = "ALIGN_MAX"
      }
    }
  }

  documentation {
    content   = "Streaming pipeline is falling behind or stopped. See docs/runbook.md 'Streaming backlog'."
    mime_type = "text/markdown"
  }
}

# Airflow tasks log PIPELINE_TASK_FAILED from on_failure_callback; count them.
resource "google_logging_metric" "pipeline_task_failed" {
  name   = "pipeline_task_failed"
  filter = "textPayload:\"PIPELINE_TASK_FAILED\" OR jsonPayload.message:\"PIPELINE_TASK_FAILED\""
  metric_descriptor {
    metric_kind = "DELTA"
    value_type  = "INT64"
  }
}

resource "google_monitoring_alert_policy" "airflow_task_failed" {
  display_name          = "Airflow pipeline task failed"
  combiner              = "OR"
  notification_channels = local.channels

  conditions {
    display_name = "PIPELINE_TASK_FAILED log entries"
    condition_threshold {
      filter          = "resource.type = one_of(\"global\", \"cloud_composer_environment\") AND metric.type = \"logging.googleapis.com/user/${google_logging_metric.pipeline_task_failed.name}\""
      comparison      = "COMPARISON_GT"
      threshold_value = 0
      duration        = "0s"
      aggregations {
        alignment_period   = "300s"
        per_series_aligner = "ALIGN_SUM"
      }
    }
  }
}

# Budget alert (alerts only - GCP budgets do not cap spend).
resource "google_billing_budget" "monthly" {
  count           = var.billing_account_id == "" ? 0 : 1
  billing_account = var.billing_account_id
  display_name    = "logistics-pipeline-monthly"

  budget_filter {
    projects = ["projects/${data.google_project.this.number}"]
  }

  amount {
    specified_amount {
      currency_code = "USD"
      units         = tostring(var.monthly_budget_usd)
    }
  }

  dynamic "threshold_rules" {
    for_each = [0.5, 0.9, 1.0]
    content {
      threshold_percent = threshold_rules.value
    }
  }

  depends_on = [google_project_service.apis]
}
