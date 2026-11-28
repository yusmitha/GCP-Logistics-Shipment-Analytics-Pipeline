-- Completeness SLI: less than 5% of today's batch went to the dead-letter table.
SELECT
  SAFE_DIVIDE(
    (SELECT COUNT(*) FROM logistics_quality.rejected_records
      WHERE pipeline = 'batch_shipments' AND DATE(rejected_at) = CURRENT_DATE()),
    (SELECT COUNT(*) FROM logistics_staging.shipments_stg)
  ) < 0.05 AS rejection_rate_ok
