# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Bronze: raw files → Delta, incrementally
# MAGIC
# MAGIC Bronze keeps the data **as delivered** (original column names and types) plus lineage columns:
# MAGIC `_batch_id`, `_source_file`, `_source_month`, `_ingested_at`.
# MAGIC
# MAGIC **Incremental:** a batch is one version of one file (`name@modificationTime`). The notebook
# MAGIC compares the files in the Volume with the batches already in `ops.ingestion_log` and loads only
# MAGIC new ones. Re-running it loads nothing; a re-published (corrected) file counts as a new batch.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

files = [f for f in dbutils.fs.ls(LANDING) if f.name.startswith("yellow_tripdata_") and f.name.endswith(".parquet")]
done = processed_batches("bronze")
todo = [(f, T.make_batch_id(f.name, f.modificationTime)) for f in files]
todo = [(f, b) for f, b in todo if b not in done]
print(f"{len(files)} files in landing, {len(todo)} new batch(es) to load")

# COMMAND ----------

for f, batch_id in sorted(todo, key=lambda x: x[0].name):
    raw = spark.read.parquet(f.path)  # one file at a time: months can differ slightly in schema
    df = T.add_ingest_metadata(raw, f.name, batch_id)
    n = df.count()
    (df.write.format("delta")
       .mode("append")
       .option("mergeSchema", "true")      # tolerate a new column appearing in a later month
       .partitionBy("_source_month")
       .saveAsTable(BRONZE_TRIPS))
    log_batch("bronze", batch_id, n, n)
    print(f"bronze  {batch_id}: {n:,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Zone lookup (265 rows), fully refreshed each run

# COMMAND ----------

zones = (spark.read.option("header", True).option("inferSchema", True)
         .csv(f"{LANDING}/taxi_zone_lookup.csv"))
zones.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(BRONZE_ZONES)
print(f"zones: {zones.count()} rows")
