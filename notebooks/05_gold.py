# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Gold: reporting tables
# MAGIC
# MAGIC | Table | Grain | Answers |
# MAGIC |---|---|---|
# MAGIC | `gold.hourly_demand` | date × hour | When is demand highest? Average fare by hour |
# MAGIC | `gold.daily_fares` | date × payment type | Average fare, tip %, fare per mile |
# MAGIC | `gold.zone_daily` | date × pickup zone | Busiest zones each day |
# MAGIC | `gold.busiest_zones_monthly` (view) | month × zone | Top zones per month with rank |
# MAGIC
# MAGIC Aggregates are rebuilt **only for months that changed** and written with `replaceWhere`,
# MAGIC which atomically swaps those month partitions and leaves the others untouched.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

# Months changed by the Silver task in this job run. When this notebook runs on its own
# (not in a job) taskValues returns debugValue, and we fall back to the months widget.
changed = dbutils.jobs.taskValues.get(taskKey="silver", key="affected_months", default=[], debugValue=None)
if changed is None:
    changed = resolve_months(MONTHS_PARAM)
months = sorted(changed)
print("rebuilding gold for:", months)

# COMMAND ----------

def overwrite_months(df, table, months):
    if not spark.catalog.tableExists(table):
        df.write.format("delta").partitionBy("pickup_month").saveAsTable(table)
    else:
        cond = "pickup_month IN (" + ", ".join(f"'{m}'" for m in months) + ")"
        df.write.format("delta").mode("overwrite").option("replaceWhere", cond).saveAsTable(table)


if months:
    silver = spark.table(SILVER_TRIPS).filter(F.col("pickup_month").isin(months))
    for name, build in T.GOLD_BUILDERS.items():
        overwrite_months(build(silver), GOLD[name], months)
        print(f"gold.{name} refreshed")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE VIEW {CATALOG}.gold.busiest_zones_monthly AS
SELECT pickup_month,
       pickup_borough,
       pickup_zone,
       SUM(trips)                                   AS trips,
       ROUND(SUM(total_revenue) / SUM(trips), 2)    AS avg_revenue_per_trip,
       RANK() OVER (PARTITION BY pickup_month ORDER BY SUM(trips) DESC) AS zone_rank
FROM {GOLD['zone_daily']}
GROUP BY pickup_month, pickup_borough, pickup_zone
""")

# COMMAND ----------

display(spark.sql(f"SELECT * FROM {CATALOG}.gold.busiest_zones_monthly WHERE zone_rank <= 10 ORDER BY pickup_month, zone_rank"))
