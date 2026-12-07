# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Common setup (run by every other notebook with `%run ./00_common`)
# MAGIC
# MAGIC * reads the job parameters (widgets)
# MAGIC * puts the repo's `src/` folder on the Python path so we can `import taxi_lakehouse`
# MAGIC * defines table names and a small logging helper

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Unity Catalog catalog")
dbutils.widgets.text("months", "2024-01,2024-02,2024-03", "Months (YYYY-MM, comma separated, or 'auto')")

CATALOG = dbutils.widgets.get("catalog").strip()
MONTHS_PARAM = dbutils.widgets.get("months").strip()

# COMMAND ----------

import os
import sys

# Serverless does not guarantee the working directory, so build an absolute
# path to <repo>/src from this notebook's own workspace path.
try:
    _nb_path = dbutils.notebook.entry_point.getDbutils().notebook().getContext().notebookPath().get()
    if not _nb_path.startswith("/Workspace"):
        _nb_path = "/Workspace" + _nb_path
    _repo_root = os.path.dirname(os.path.dirname(_nb_path))
except Exception:  # fall back to the notebook's folder if the context API is unavailable
    _repo_root = os.path.dirname(os.getcwd())
_src = os.path.join(_repo_root, "src")
if not os.path.isdir(os.path.join(_src, "taxi_lakehouse")):
    raise ImportError(f"Could not find src/taxi_lakehouse under {_repo_root}. "
                      "Open the notebooks from the repo's Git folder so src/ sits next to notebooks/.")
if _src not in sys.path:
    sys.path.insert(0, _src)

from pyspark.sql import functions as F  # noqa: E402

from taxi_lakehouse import transforms as T  # noqa: E402
from taxi_lakehouse.schemas import SILVER_CONSTRAINTS, SILVER_TRIPS_DDL  # noqa: E402

# COMMAND ----------

LANDING = f"/Volumes/{CATALOG}/bronze/landing"           # raw files land here
BRONZE_TRIPS = f"{CATALOG}.bronze.yellow_trips"
BRONZE_ZONES = f"{CATALOG}.bronze.taxi_zones"
SILVER_TRIPS = f"{CATALOG}.silver.yellow_trips"
SILVER_REJECTS = f"{CATALOG}.silver.yellow_trips_rejected"
GOLD = {name: f"{CATALOG}.gold.{name}" for name in T.GOLD_BUILDERS}
INGEST_LOG = f"{CATALOG}.ops.ingestion_log"


def resolve_months(param: str):
    """'2024-01,2024-02' -> list.  'auto' -> the 4 months ending 2 months ago
    (the TLC publishes each month's file with roughly a two-month delay)."""
    if param.lower() != "auto":
        return [m.strip() for m in param.split(",") if m.strip()]
    import datetime as dt
    first = dt.date.today().replace(day=1)
    out = []
    for back in range(2, 6):
        y, m = first.year, first.month - back
        while m <= 0:
            y, m = y - 1, m + 12
        out.append(f"{y:04d}-{m:02d}")
    return sorted(out)


def log_batch(layer, batch_id, rows_in, rows_written, rows_rejected=0):
    spark.createDataFrame(
        [(layer, batch_id, int(rows_in), int(rows_written), int(rows_rejected))],
        "layer string, batch_id string, rows_in long, rows_written long, rows_rejected long",
    ).withColumn("processed_at", F.current_timestamp()).write.mode("append").saveAsTable(INGEST_LOG)


def processed_batches(layer):
    if not spark.catalog.tableExists(INGEST_LOG):
        return set()
    return {r.batch_id for r in spark.table(INGEST_LOG).filter(F.col("layer") == layer).select("batch_id").collect()}


print(f"catalog={CATALOG}  months={MONTHS_PARAM}  landing={LANDING}")
