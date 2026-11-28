-- Investigation (not a check): which fields cause the most rejections in the last 7 days?
SELECT SPLIT(err, ':')[OFFSET(0)] AS field, COUNT(*) AS n
FROM logistics_quality.rejected_records, UNNEST(errors) AS err
WHERE DATE(rejected_at) >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
GROUP BY field
ORDER BY n DESC
