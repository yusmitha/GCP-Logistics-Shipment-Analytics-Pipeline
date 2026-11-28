-- =============================================================================
-- 03  Star schema for BI (rebuilt daily by Airflow task `build_dimensional_model`)
--
--   fact_shipments ── dim_date (shipment_date_key, expected/actual date keys)
--        │        ── dim_location (origin_location_key, destination_location_key)
--        │        ── dim_carrier
--        │        ── dim_service
--        └──────── dim_customer
-- =============================================================================

CREATE OR REPLACE TABLE logistics_analytics.dim_date AS
SELECT
  CAST(FORMAT_DATE('%Y%m%d', d) AS INT64)          AS date_key,
  d                                                AS full_date,
  EXTRACT(YEAR FROM d)                             AS year,
  EXTRACT(QUARTER FROM d)                          AS quarter,
  EXTRACT(MONTH FROM d)                            AS month,
  FORMAT_DATE('%b', d)                             AS month_name,
  EXTRACT(ISOWEEK FROM d)                          AS iso_week,
  FORMAT_DATE('%A', d)                             AS day_name,
  EXTRACT(DAYOFWEEK FROM d) IN (1, 7)              AS is_weekend,
  EXTRACT(MONTH FROM d) IN (11, 12)                AS is_peak_season
FROM UNNEST(GENERATE_DATE_ARRAY('2024-01-01', '2027-12-31')) AS d;

CREATE OR REPLACE TABLE logistics_analytics.dim_location AS
SELECT
  FARM_FINGERPRINT(city) AS location_key,
  city,
  MAX(region)       AS region,        -- MAX ignores the NULLs from destination rows
  MAX(warehouse_id) AS warehouse_id
FROM (
  SELECT origin_city AS city, region, warehouse_id FROM logistics_curated.shipments
  UNION ALL
  SELECT destination_city, NULL, NULL FROM logistics_curated.shipments
)
GROUP BY city;

CREATE OR REPLACE TABLE logistics_analytics.dim_carrier AS
SELECT FARM_FINGERPRINT(carrier) AS carrier_key, carrier AS carrier_name
FROM logistics_curated.shipments GROUP BY carrier;

CREATE OR REPLACE TABLE logistics_analytics.dim_service AS
SELECT
  FARM_FINGERPRINT(service_type) AS service_key,
  service_type,
  CASE service_type WHEN 'Overnight' THEN 1 WHEN 'Express' THEN 2 WHEN 'Ground' THEN 3 ELSE 4 END AS speed_rank
FROM logistics_curated.shipments GROUP BY service_type;

CREATE OR REPLACE TABLE logistics_analytics.dim_customer AS
SELECT
  FARM_FINGERPRINT(customer_id) AS customer_key,
  customer_id,
  MIN(shipment_date) AS first_shipment_date,
  COUNT(*)           AS lifetime_shipments,
  CASE WHEN COUNT(*) >= 15 THEN 'High volume' WHEN COUNT(*) >= 8 THEN 'Regular' ELSE 'Occasional' END AS customer_segment
FROM logistics_curated.shipments GROUP BY customer_id;

CREATE OR REPLACE TABLE logistics_analytics.fact_shipments
PARTITION BY shipment_date
CLUSTER BY carrier_key, service_key
AS
SELECT
  s.shipment_id,
  s.shipment_date,
  CAST(FORMAT_DATE('%Y%m%d', s.shipment_date) AS INT64)        AS shipment_date_key,
  CAST(FORMAT_DATE('%Y%m%d', s.expected_delivery_date) AS INT64) AS expected_date_key,
  CAST(FORMAT_DATE('%Y%m%d', s.actual_delivery_date) AS INT64)   AS actual_date_key,
  FARM_FINGERPRINT(s.customer_id)      AS customer_key,
  FARM_FINGERPRINT(s.origin_city)      AS origin_location_key,
  FARM_FINGERPRINT(s.destination_city) AS destination_location_key,
  FARM_FINGERPRINT(s.carrier)          AS carrier_key,
  FARM_FINGERPRINT(s.service_type)     AS service_key,
  s.shipment_status,
  s.delay_reason,
  s.package_weight_kg,
  s.shipping_cost,
  s.distance_miles,
  s.transit_days,
  s.delay_days,
  s.is_delayed,
  s.is_on_time
FROM logistics_curated.shipments AS s;
