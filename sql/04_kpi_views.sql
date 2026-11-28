-- =============================================================================
-- 04  KPI views consumed by Power BI
-- Views cost nothing to store; the materialized view in 05 pre-aggregates the
-- hottest query so the dashboard stays fast and cheap.
-- =============================================================================

-- Daily operational KPIs ----------------------------------------------------------
CREATE OR REPLACE VIEW logistics_analytics.vw_daily_kpis AS
SELECT
  shipment_date,
  region,
  service_type,
  COUNT(*)                                                    AS shipments,
  COUNTIF(shipment_status = 'Delivered')                      AS delivered,
  COUNTIF(is_on_time)                                         AS on_time_deliveries,
  SAFE_DIVIDE(COUNTIF(is_on_time), COUNTIF(shipment_status = 'Delivered')) AS on_time_rate,
  COUNTIF(is_delayed)                                         AS delayed_shipments,
  COUNTIF(shipment_status = 'Exception')                      AS exceptions,
  AVG(transit_days)                                           AS avg_transit_days,
  SUM(shipping_cost)                                          AS revenue,
  SUM(package_weight_kg)                                      AS total_weight_kg
FROM logistics_curated.shipments
GROUP BY shipment_date, region, service_type;

-- Route performance (window functions: rank routes within each origin) -------------
CREATE OR REPLACE VIEW logistics_analytics.vw_route_performance AS
WITH r AS (
  SELECT
    origin_city, destination_city, route,
    COUNT(*)                                   AS delivered_shipments,
    AVG(CAST(is_on_time AS INT64))             AS on_time_rate,
    AVG(transit_days)                          AS avg_transit_days,
    APPROX_QUANTILES(transit_days, 100)[OFFSET(90)] AS p90_transit_days,
    AVG(distance_miles)                        AS avg_distance_miles
  FROM logistics_curated.shipments
  WHERE shipment_status = 'Delivered'
  GROUP BY origin_city, destination_city, route
  HAVING COUNT(*) >= 30
)
SELECT
  r.*,
  RANK() OVER (PARTITION BY origin_city ORDER BY on_time_rate ASC) AS worst_route_rank_from_origin
FROM r;

-- Delay root causes --------------------------------------------------------------
CREATE OR REPLACE VIEW logistics_analytics.vw_delay_reasons AS
WITH d AS (
  SELECT
    DATE_TRUNC(shipment_date, MONTH) AS month,
    region,
    carrier,
    delay_reason,
    COUNT(*)        AS delayed_shipments,
    AVG(delay_days) AS avg_delay_days
  FROM logistics_curated.shipments
  WHERE is_delayed AND delay_reason IS NOT NULL
  GROUP BY month, region, carrier, delay_reason
)
SELECT
  d.*,
  SAFE_DIVIDE(delayed_shipments, SUM(delayed_shipments) OVER (PARTITION BY month)) AS share_of_month_delays
FROM d;

-- Carrier scorecard with month-over-month change ----------------------------------
CREATE OR REPLACE VIEW logistics_analytics.vw_carrier_scorecard AS
WITH m AS (
  SELECT
    DATE_TRUNC(shipment_date, MONTH) AS month,
    carrier,
    COUNT(*) AS shipments,
    SAFE_DIVIDE(COUNTIF(is_on_time), COUNTIF(shipment_status = 'Delivered')) AS on_time_rate,
    SAFE_DIVIDE(SUM(shipping_cost), SUM(package_weight_kg)) AS revenue_per_kg
  FROM logistics_curated.shipments
  GROUP BY month, carrier
)
SELECT
  m.*,
  on_time_rate - LAG(on_time_rate) OVER (PARTITION BY carrier ORDER BY month) AS on_time_rate_mom_change
FROM m;

-- Latest known status per shipment from the streaming events ------------------------
CREATE OR REPLACE VIEW logistics_analytics.vw_latest_tracking_status AS
SELECT * EXCEPT (rn)
FROM (
  SELECT
    shipment_id, event_type AS latest_event, event_timestamp, facility_city, exception_code,
    ROW_NUMBER() OVER (PARTITION BY shipment_id ORDER BY event_timestamp DESC) AS rn
  FROM logistics_curated.shipment_events
  WHERE event_timestamp >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)  -- prunes partitions
)
WHERE rn = 1;
