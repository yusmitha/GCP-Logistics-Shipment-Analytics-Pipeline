-- =============================================================================
-- 07  Cost & performance evidence (run these and screenshot the results for docs/)
-- =============================================================================

-- A. Partition pruning: compare "bytes processed" in the console for these two.
--    The first scans one month of partitions; the second scans the whole table.
SELECT region, COUNT(*) FROM logistics_curated.shipments
WHERE shipment_date BETWEEN '2026-10-01' AND '2026-10-31' GROUP BY region;

SELECT region, COUNT(*) FROM logistics_curated.shipments
WHERE EXTRACT(MONTH FROM ingestion_timestamp) = 10 GROUP BY region;

-- B. Which queries cost the most in the last 7 days (INFORMATION_SCHEMA)
SELECT
  user_email,
  LEFT(query, 120)                       AS query_preview,
  total_bytes_processed / POW(1024, 3)   AS gb_processed,
  total_slot_ms / 1000                   AS slot_seconds,
  creation_time
FROM `region-us`.INFORMATION_SCHEMA.JOBS_BY_PROJECT
WHERE creation_time >= TIMESTAMP_SUB(CURRENT_TIMESTAMP(), INTERVAL 7 DAY)
  AND job_type = 'QUERY'
ORDER BY total_bytes_processed DESC
LIMIT 20;

-- C. Storage per table
SELECT table_schema, table_name, ROUND(total_logical_bytes / POW(1024, 2), 1) AS logical_mb, total_rows
FROM `region-us`.INFORMATION_SCHEMA.TABLE_STORAGE
WHERE table_schema LIKE 'logistics_%'
ORDER BY total_logical_bytes DESC;
