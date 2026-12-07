# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Setup: schemas, landing volume, Silver table
# MAGIC
# MAGIC Safe to run any number of times (everything is `IF NOT EXISTS`).
# MAGIC
# MAGIC | Layer | What lives there |
# MAGIC |---|---|
# MAGIC | `bronze` | raw trips exactly as delivered + a Volume for the raw files |
# MAGIC | `silver` | cleaned, typed, de-duplicated trips joined to zone names |
# MAGIC | `gold` | small aggregate tables for reporting |
# MAGIC | `ops` | the ingestion log (which file versions each layer has processed) |

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

for schema in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.bronze.landing")

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {INGEST_LOG} (
        layer STRING, batch_id STRING, rows_in BIGINT, rows_written BIGINT,
        rows_rejected BIGINT, processed_at TIMESTAMP)
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Silver table, created explicitly
# MAGIC Declaring the schema up front turns on Delta **schema enforcement**: a later write with a wrong
# MAGIC column name or type fails instead of quietly changing the table. `PARTITIONED BY (pickup_month)`
# MAGIC stores each month in its own folder, so a query or MERGE for one month only touches that folder.

# COMMAND ----------

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {SILVER_TRIPS} ({SILVER_TRIPS_DDL})
    USING DELTA
    PARTITIONED BY (pickup_month)
    COMMENT 'Cleaned NYC yellow taxi trips, one row per trip_id'
""")

existing = {
    r.key.replace("delta.constraints.", "")
    for r in spark.sql(f"SHOW TBLPROPERTIES {SILVER_TRIPS}").collect()
    if r.key.startswith("delta.constraints.")
}
for name, rule in SILVER_CONSTRAINTS.items():
    if name.lower() not in existing:
        spark.sql(f"ALTER TABLE {SILVER_TRIPS} ADD CONSTRAINT {name} CHECK ({rule})")

display(spark.sql(f"SHOW TBLPROPERTIES {SILVER_TRIPS}").filter("key LIKE 'delta.constraints%'"))
