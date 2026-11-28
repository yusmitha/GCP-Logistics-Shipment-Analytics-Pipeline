-- Freshness SLI: curated data loaded within the last 26 hours.
SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(ingestion_timestamp), HOUR) <= 26 AS is_fresh
FROM logistics_curated.shipments
