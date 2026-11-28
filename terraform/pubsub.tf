resource "google_pubsub_topic" "shipment_events" {
  name                       = "shipment-events"
  labels                     = local.labels
  message_retention_duration = "86400s"

  depends_on = [google_project_service.apis]
}

# Dataflow manages acknowledgements itself, so Pub/Sub dead-letter policies are not
# used here. Bad messages are routed to logistics_quality.rejected_records by the
# pipeline instead (see pipelines/streaming/shipment_events_pipeline.py).
resource "google_pubsub_subscription" "dataflow" {
  name                       = "shipment-events-dataflow"
  topic                      = google_pubsub_topic.shipment_events.id
  ack_deadline_seconds       = 60
  message_retention_duration = "86400s"
  labels                     = local.labels

  expiration_policy { ttl = "" } # never expire
}

data "google_project" "this" {}
