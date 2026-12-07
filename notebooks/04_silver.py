# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Silver: clean, de-duplicate, join zones, MERGE
# MAGIC
# MAGIC For every Bronze batch Silver has not processed yet:
# MAGIC 1. **enforce the schema**: map raw names onto clean snake_case names and cast every column
# MAGIC 2. **validate**: tag rows that break a rule (zero distance, negative fare, bad timestamps, …)
# MAGIC    and send them to a quarantine table instead of dropping them silently
# MAGIC 3. **de-duplicate** on a deterministic `trip_id`
# MAGIC 4. **join** pickup and dropoff zone names (broadcast join)
# MAGIC 5. **MERGE** into the partitioned Silver table: update trips we already have, insert new ones

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

from delta.tables import DeltaTable

bronze_batches = {r._batch_id for r in spark.table(BRONZE_TRIPS).select("_batch_id").distinct().collect()}
pending = sorted(bronze_batches - processed_batches("silver"))
print(f"{len(pending)} bronze batch(es) waiting for silver: {pending}")

zones = spark.table(BRONZE_ZONES)
affected_months = set()

# COMMAND ----------

for batch_id in pending:
    bronze = spark.table(BRONZE_TRIPS).filter(F.col("_batch_id") == batch_id)
    clean, rejected = T.build_silver(bronze, zones)
    # No clean.cache(): DataFrame caching is not available on serverless compute by default.

    rows_in = bronze.count()
    n_clean = clean.count()
    n_rejected = rejected.count()
    months = [r.pickup_month for r in clean.select("pickup_month").distinct().collect()]

    if n_clean:
        # The literal month list lets Delta skip every other partition (partition pruning).
        month_list = ", ".join(f"'{m}'" for m in months)
        (DeltaTable.forName(spark, SILVER_TRIPS).alias("t")
            .merge(clean.alias("s"),
                   f"t.pickup_month IN ({month_list}) AND t.pickup_month = s.pickup_month "
                   f"AND t.trip_id = s.trip_id")
            .whenMatchedUpdateAll()       # trip already in Silver -> take the newer values
            .whenNotMatchedInsertAll()    # brand-new trip -> insert
            .execute())

    if n_rejected:
        (rejected.write.format("delta").mode("append").option("mergeSchema", "true")
                 .saveAsTable(SILVER_REJECTS))

    log_batch("silver", batch_id, rows_in, n_clean, n_rejected)
    affected_months.update(months)
    print(f"silver  {batch_id}: in={rows_in:,} clean={n_clean:,} rejected={n_rejected:,} "
          f"duplicates={rows_in - n_clean - n_rejected:,}")

# COMMAND ----------

# Hand the list of changed months to the Gold task (Databricks Jobs task values).
dbutils.jobs.taskValues.set(key="affected_months", value=sorted(affected_months))
print("affected months:", sorted(affected_months))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Why were rows rejected?

# COMMAND ----------

if spark.catalog.tableExists(SILVER_REJECTS):
    display(spark.table(SILVER_REJECTS).groupBy("_source_file", "reject_reason").count()
            .orderBy("_source_file", F.desc("count")))
