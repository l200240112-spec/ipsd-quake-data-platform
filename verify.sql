-- Harus 0 baris.
SELECT event_id, COUNT(*) FROM fact_earthquake GROUP BY event_id HAVING COUNT(*) > 1;
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS unique_ids,
       MIN(event_time_utc), MAX(event_time_utc) FROM fact_earthquake;
SELECT * FROM pipeline_run_audit ORDER BY created_at DESC;
SELECT reason, COUNT(*) FROM rejected_events
WHERE run_id = (SELECT run_id FROM pipeline_run_audit WHERE status = 'SUCCESS' ORDER BY created_at DESC LIMIT 1)
GROUP BY reason ORDER BY 2 DESC;
-- Insight lintas dimensi: kedalaman vs flag tsunami dan significance, per wilayah.
SELECT region, depth_category, COUNT(*) AS events, ROUND(AVG(significance), 1) AS avg_sig,
       ROUND(100.0 * AVG(tsunami), 2) AS tsunami_pct,
       COUNT(alert) AS events_with_alert
FROM fact_earthquake GROUP BY region, depth_category HAVING COUNT(*) >= 10
ORDER BY region, depth_category;
