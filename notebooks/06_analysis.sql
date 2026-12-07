-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 06 · Analysis with Spark SQL
-- MAGIC Run on any SQL warehouse or serverless notebook. Change `workspace` if you used a different catalog.
-- MAGIC Each result can be turned into a chart with the **+ → Visualization** button under the cell.

-- COMMAND ----------

USE CATALOG workspace;

-- COMMAND ----------

-- 1. Demand by hour of day (all months): when are taxis busiest?
SELECT pickup_hour,
       SUM(trips)                                   AS trips,
       ROUND(SUM(avg_fare * trips) / SUM(trips), 2) AS avg_fare   -- weighted, not an average of averages
FROM gold.hourly_demand
GROUP BY pickup_hour
ORDER BY pickup_hour;

-- COMMAND ----------

-- 2. Top 10 pickup zones per month
SELECT * FROM gold.busiest_zones_monthly
WHERE zone_rank <= 10
ORDER BY pickup_month, zone_rank;

-- COMMAND ----------

-- 3. Average fare and tip % by payment type
SELECT payment_type_desc,
       SUM(trips)                                       AS trips,
       ROUND(SUM(avg_fare * trips) / SUM(trips), 2)     AS avg_fare,
       ROUND(AVG(avg_tip_pct), 1)                       AS avg_tip_pct
FROM gold.daily_fares
GROUP BY payment_type_desc
ORDER BY trips DESC;

-- COMMAND ----------

-- 4. Weekday vs weekend demand, straight from Silver
SELECT CASE WHEN pickup_day_of_week IN ('Sat', 'Sun') THEN 'Weekend' ELSE 'Weekday' END AS day_type,
       pickup_hour,
       COUNT(*) / COUNT(DISTINCT pickup_date) AS avg_trips_per_day
FROM silver.yellow_trips
GROUP BY 1, 2
ORDER BY 1, 2;

-- COMMAND ----------

-- 5. Data quality: what did Silver reject, per file?
SELECT batch_id, rows_in, rows_written, rows_rejected,
       rows_in - rows_written - rows_rejected AS duplicates_removed,
       ROUND(100 * rows_rejected / rows_in, 2) AS pct_rejected
FROM ops.ingestion_log
WHERE layer = 'silver'
ORDER BY processed_at;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Delta Lake features worth showing in an interview

-- COMMAND ----------

-- Every write is a new table version: see the MERGE operations and their metrics
DESCRIBE HISTORY silver.yellow_trips;

-- COMMAND ----------

-- Time travel: row count as of the first version
SELECT COUNT(*) FROM silver.yellow_trips VERSION AS OF 1;

-- COMMAND ----------

-- Compact small files and co-locate rows by zone for faster zone filters
OPTIMIZE silver.yellow_trips ZORDER BY (pu_location_id);
