-- Streaming SLI: newest event processed within the last 15 minutes (only while the stream runs).
SELECT TIMESTAMP_DIFF(CURRENT_TIMESTAMP(), MAX(processing_timestamp), MINUTE) <= 15 AS stream_is_live
FROM logistics_curated.shipment_events
WHERE DATE(event_timestamp) >= DATE_SUB(CURRENT_DATE(), INTERVAL 1 DAY)
