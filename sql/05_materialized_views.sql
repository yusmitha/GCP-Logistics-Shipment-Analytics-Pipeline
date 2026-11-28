-- =============================================================================
-- 05  Materialized view for the dashboard's main page
-- BigQuery refreshes it incrementally when the base table changes and can
-- rewrite matching queries against the base table to use it automatically.
-- =============================================================================

CREATE MATERIALIZED VIEW IF NOT EXISTS logistics_analytics.mv_monthly_region_kpis
CLUSTER BY region, carrier
OPTIONS (enable_refresh = TRUE, refresh_interval_minutes = 60)
AS
SELECT
  DATE_TRUNC(shipment_date, MONTH)                    AS month,
  region,
  carrier,
  COUNT(*)                                            AS shipments,
  COUNTIF(shipment_status = 'Delivered')              AS delivered,
  COUNTIF(is_on_time)                                 AS on_time_deliveries,
  COUNTIF(is_delayed)                                 AS delayed_shipments,
  SUM(shipping_cost)                                  AS revenue,
  SUM(transit_days)                                   AS sum_transit_days   -- AVG = sum / delivered in Power BI
FROM logistics_curated.shipments
GROUP BY month, region, carrier;
