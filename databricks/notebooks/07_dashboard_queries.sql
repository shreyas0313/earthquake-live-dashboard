-- Databricks notebook source
-- MAGIC %md
-- Dashboard datasets. Create an AI/BI dashboard and add each query below as a dataset.
-- If your catalog or schema is not "workspace.earthquake", change the names first.

-- COMMAND ----------

-- KPI tiles
SELECT COUNT(*) AS events_total,
       SUM(CASE WHEN time_utc >= current_timestamp() - INTERVAL 30 DAYS THEN 1 ELSE 0 END) AS events_last_30_days,
       MAX(magnitude) AS largest_all_time,
       SUM(COALESCE(tsunami, 0)) AS tsunami_flags
FROM workspace.earthquake.silver_earthquakes

-- COMMAND ----------

-- Daily trend (last 60 days)
SELECT event_date, events, m5_plus
FROM workspace.earthquake.gold_daily_summary
WHERE event_date >= current_date() - INTERVAL 60 DAYS
ORDER BY event_date

-- COMMAND ----------

-- Magnitude bands, in size order
SELECT magnitude_band, events
FROM workspace.earthquake.gold_magnitude_summary
ORDER BY CASE magnitude_band
           WHEN 'under 4' THEN 1 WHEN '4 to 4.9' THEN 2 WHEN '5 to 5.9' THEN 3
           WHEN '6 to 6.9' THEN 4 ELSE 5 END

-- COMMAND ----------

-- Top 10 regions
SELECT region, events, max_magnitude
FROM workspace.earthquake.gold_region_summary
ORDER BY events DESC
LIMIT 10

-- COMMAND ----------

-- Map of the last 30 days
SELECT latitude, longitude, magnitude, place, time_utc
FROM workspace.earthquake.gold_events_last_30_days

-- COMMAND ----------

-- Depth against magnitude, last 30 days
SELECT depth_km, magnitude, depth_class
FROM workspace.earthquake.gold_events_last_30_days
WHERE magnitude IS NOT NULL AND depth_km IS NOT NULL

-- COMMAND ----------

-- Data freshness (shown as a text tile)
SELECT last_fetch_at, latest_event_date, total_events, last_quality_check_at, refreshed_at
FROM workspace.earthquake.gold_pipeline_health

-- COMMAND ----------

-- Data quality history (for a monitoring page)
SELECT run_id, check_name, passed, blocking, detail, checked_at
FROM workspace.earthquake.dq_results
ORDER BY checked_at DESC
LIMIT 50
