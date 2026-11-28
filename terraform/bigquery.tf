resource "google_bigquery_dataset" "datasets" {
  for_each = {
    logistics_staging   = "Landing tables written by Dataflow; truncated each run"
    logistics_curated   = "Cleansed, de-duplicated source of truth"
    logistics_analytics = "Dimensional model, KPI views, Spark outputs"
    logistics_quality   = "Dead-letter records and data-quality results"
  }
  dataset_id                 = each.key
  description                = each.value
  location                   = var.bq_location
  labels                     = local.labels
  delete_contents_on_destroy = true

  depends_on = [google_project_service.apis]
}

resource "google_bigquery_table" "shipments" {
  dataset_id          = google_bigquery_dataset.datasets["logistics_curated"].dataset_id
  table_id            = "shipments"
  description         = "One row per shipment; loaded by MERGE from staging"
  schema              = file("${local.schema_dir}/shipments_curated.json")
  clustering          = ["region", "service_type", "carrier", "shipment_status"]
  deletion_protection = false
  labels              = local.labels

  time_partitioning {
    type  = "DAY"
    field = "shipment_date"
  }
}

resource "google_bigquery_table" "shipment_events" {
  dataset_id          = google_bigquery_dataset.datasets["logistics_curated"].dataset_id
  table_id            = "shipment_events"
  schema              = file("${local.schema_dir}/shipment_events.json")
  clustering          = ["shipment_id", "event_type"]
  deletion_protection = false
  labels              = local.labels

  time_partitioning {
    type          = "DAY"
    field         = "event_timestamp"
    expiration_ms = 400 * 24 * 60 * 60 * 1000
  }
}

resource "google_bigquery_table" "event_counts_1min" {
  dataset_id          = google_bigquery_dataset.datasets["logistics_curated"].dataset_id
  table_id            = "event_counts_1min"
  description         = "Rows are deltas (late firings DISCARDING): SUM(event_count) per window"
  schema              = file("${local.schema_dir}/event_counts_1min.json")
  deletion_protection = false
  labels              = local.labels

  time_partitioning {
    type  = "DAY"
    field = "window_start"
  }
}

resource "google_bigquery_table" "rejected_records" {
  dataset_id          = google_bigquery_dataset.datasets["logistics_quality"].dataset_id
  table_id            = "rejected_records"
  schema              = file("${local.schema_dir}/rejected_records.json")
  clustering          = ["pipeline"]
  deletion_protection = false
  labels              = local.labels

  time_partitioning {
    type          = "DAY"
    field         = "rejected_at"
    expiration_ms = 90 * 24 * 60 * 60 * 1000
  }
}
