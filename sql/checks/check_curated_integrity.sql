-- One row of booleans; Airflow's BigQueryCheckOperator fails if any value is FALSE.
SELECT
  COUNT(*) > 0                                                                AS has_rows,
  COUNT(*) = COUNT(DISTINCT shipment_id)                                      AS no_duplicate_ids,
  COUNTIF(customer_id IS NULL OR carrier IS NULL) = 0                         AS no_null_keys,
  COUNTIF(expected_delivery_date < shipment_date) = 0                         AS valid_date_order,
  COUNTIF(shipment_status = 'Delivered' AND actual_delivery_date IS NULL) = 0 AS delivered_have_dates
FROM logistics_curated.shipments
