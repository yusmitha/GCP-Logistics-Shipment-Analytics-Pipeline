-- =============================================================================
-- 02  Incremental upsert: staging -> curated  (idempotent; safe to re-run / backfill)
-- Run by Airflow task `merge_to_curated` after every batch Dataflow job.
--
-- Why MERGE instead of append?
--   * Upstream systems re-send shipments when status changes (In Transit -> Delivered).
--   * Re-running a failed day must not create duplicates.
-- The WHEN MATCHED condition only rewrites rows that actually changed, which keeps
-- DML cost and table churn low.
-- =============================================================================

MERGE logistics_curated.shipments AS t
USING (
  -- Defensive de-dup inside staging as well (the pipeline already de-dups per run).
  SELECT * EXCEPT (rn)
  FROM (
    SELECT s.*, ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY ingestion_timestamp DESC) AS rn
    FROM logistics_staging.shipments_stg AS s
  )
  WHERE rn = 1
) AS s
ON t.shipment_id = s.shipment_id
WHEN MATCHED AND (
     t.shipment_status != s.shipment_status
  OR IFNULL(t.actual_delivery_date, DATE '1900-01-01') != IFNULL(s.actual_delivery_date, DATE '1900-01-01')
  OR IFNULL(t.delay_reason, '') != IFNULL(s.delay_reason, '')
  OR t.shipping_cost != s.shipping_cost
) THEN UPDATE SET
  shipment_status      = s.shipment_status,
  actual_delivery_date = s.actual_delivery_date,
  delay_reason         = s.delay_reason,
  shipping_cost        = s.shipping_cost,
  transit_days         = s.transit_days,
  delay_days           = s.delay_days,
  is_delayed           = s.is_delayed,
  is_on_time           = s.is_on_time,
  warehouse_id         = IFNULL(s.warehouse_id, t.warehouse_id),
  ingestion_timestamp  = s.ingestion_timestamp
WHEN NOT MATCHED THEN INSERT ROW;
