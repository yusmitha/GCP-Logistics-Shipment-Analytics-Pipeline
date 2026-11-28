-- =============================================================================
-- 01  Datasets and core tables
-- Terraform (terraform/bigquery.tf) creates the same objects. Use this file only
-- if you are following the manual path on Day 4, before Terraform on Day 11.
--   bq query --use_legacy_sql=false < sql/01_create_datasets_and_tables.sql
-- Table references omit the project, so they resolve to your default project.
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS logistics_staging OPTIONS (location = 'US', description = 'Landing tables written by Dataflow; truncated each run');
CREATE SCHEMA IF NOT EXISTS logistics_curated OPTIONS (location = 'US', description = 'Cleansed, de-duplicated source of truth');
CREATE SCHEMA IF NOT EXISTS logistics_analytics OPTIONS (location = 'US', description = 'Dimensional model, KPI views, Spark outputs');
CREATE SCHEMA IF NOT EXISTS logistics_quality OPTIONS (location = 'US', description = 'Dead-letter records and data-quality results');

-- Curated shipments --------------------------------------------------------------
-- Partition by shipment_date: almost every dashboard query filters on a date range,
-- so BigQuery scans only the partitions it needs.
-- Cluster by the columns most often used in WHERE / GROUP BY.
CREATE TABLE IF NOT EXISTS logistics_curated.shipments (
  shipment_id            STRING  NOT NULL,
  customer_id            STRING  NOT NULL,
  origin_city            STRING  NOT NULL,
  destination_city       STRING  NOT NULL,
  shipment_date          DATE    NOT NULL,
  expected_delivery_date DATE    NOT NULL,
  actual_delivery_date   DATE,
  shipment_status        STRING  NOT NULL,
  service_type           STRING  NOT NULL,
  package_weight_kg      FLOAT64 NOT NULL,
  shipping_cost          NUMERIC NOT NULL,
  distance_miles         INT64   NOT NULL,
  carrier                STRING  NOT NULL,
  delay_reason           STRING,
  region                 STRING  NOT NULL,
  warehouse_id           STRING,
  route                  STRING  NOT NULL,
  transit_days           INT64,
  delay_days             INT64,
  is_delayed             BOOL    NOT NULL,
  is_on_time             BOOL,
  ingestion_timestamp    TIMESTAMP NOT NULL
)
PARTITION BY shipment_date
CLUSTER BY region, service_type, carrier, shipment_status
OPTIONS (
  description = 'One row per shipment. Loaded by MERGE from logistics_staging.shipments_stg.',
  require_partition_filter = FALSE
);

-- Streaming tracking events ------------------------------------------------------
CREATE TABLE IF NOT EXISTS logistics_curated.shipment_events (
  event_id             STRING    NOT NULL,
  shipment_id          STRING    NOT NULL,
  event_type           STRING    NOT NULL,
  event_timestamp      TIMESTAMP NOT NULL,
  facility_city        STRING,
  carrier              STRING,
  latitude             FLOAT64,
  longitude            FLOAT64,
  exception_code       STRING,
  processing_timestamp TIMESTAMP NOT NULL
)
PARTITION BY DATE(event_timestamp)
CLUSTER BY shipment_id, event_type
OPTIONS (partition_expiration_days = 400);

CREATE TABLE IF NOT EXISTS logistics_curated.event_counts_1min (
  window_start TIMESTAMP NOT NULL,
  window_end   TIMESTAMP NOT NULL,
  event_type   STRING    NOT NULL,
  event_count  INT64     NOT NULL
)
PARTITION BY DATE(window_start)
OPTIONS (description = 'Rows are deltas (late firings are DISCARDING): SUM(event_count) per window.');

-- Dead letters -----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS logistics_quality.rejected_records (
  pipeline    STRING NOT NULL,
  raw_record  STRING NOT NULL,
  errors      ARRAY<STRING>,
  rejected_at TIMESTAMP NOT NULL
)
PARTITION BY DATE(rejected_at)
CLUSTER BY pipeline
OPTIONS (partition_expiration_days = 90);

CREATE TABLE IF NOT EXISTS logistics_quality.check_results (
  run_id     STRING,
  check_name STRING,
  passed     BOOL,
  observed   STRING,
  checked_at TIMESTAMP
)
PARTITION BY DATE(checked_at);
