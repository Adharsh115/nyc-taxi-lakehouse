"""Run the whole Bronze -> Silver -> Gold pipeline on your laptop.

Same transformation code as the Databricks notebooks (src/taxi_lakehouse),
same incremental logic, same MERGE keys. The only difference is storage:
Databricks uses Spark's Delta Lake integration; locally we use the
`deltalake` Python package, which reads and writes the same Delta format
(including MERGE and replaceWhere-style partition overwrites).

    pip install -r requirements-dev.txt
    python local/make_sample_data.py 2024-01 2024-02
    python local/run_local.py
"""
import glob
import os
import shutil
import sys
import tempfile
import time
import uuid

import pyarrow.parquet as pq
from deltalake import DeltaTable, write_deltalake
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "src"))

from taxi_lakehouse import transforms as T  # noqa: E402
from taxi_lakehouse.schemas import SILVER_CONSTRAINTS  # noqa: E402

LANDING = os.path.join(HERE, "data", "landing")
WAREHOUSE = os.path.join(HERE, "warehouse")


def path(table):  # "silver.yellow_trips" -> local/warehouse/silver/yellow_trips
    return os.path.join(WAREHOUSE, *table.split("."))


def exists(table):
    return DeltaTable.is_deltatable(path(table))


# --------------------------------------------------------------------------- #
# Tiny storage layer: Spark DataFrame <-> Delta table on disk via delta-rs
# --------------------------------------------------------------------------- #
_SCRATCH = tempfile.mkdtemp(prefix="spark_to_delta_")


def to_arrow(df):
    """Spark DataFrame -> Arrow table, via a temporary Parquet folder.

    Going through Parquet (instead of pandas) keeps millions of rows fast and
    within memory; the real TLC months are ~3.5M rows each."""
    out = os.path.join(_SCRATCH, uuid.uuid4().hex)
    df.write.parquet(out)
    tbl = pq.read_table(out)
    shutil.rmtree(out, ignore_errors=True)
    return tbl


def read(spark, table):
    """Delta table -> Spark DataFrame: read the table's current Parquet files.

    The Delta log (via delta-rs) says which files are live; `basePath` lets Spark
    recover partition columns such as pickup_month from the folder names."""
    files = DeltaTable(path(table)).file_uris()
    return spark.read.option("basePath", path(table)).parquet(*files)


def append(df, table, partition_by=None):
    write_deltalake(path(table), to_arrow(df), mode="append", partition_by=partition_by,
                    schema_mode="merge")


def merge_upsert(df, table, keys, partition_col):
    """Same semantics as the notebook's DeltaTable.merge(...)."""
    src = to_arrow(df)
    if not exists(table):
        write_deltalake(path(table), src, partition_by=[partition_col])
        return
    months = sorted(set(src.column(partition_col).to_pylist()))
    predicate = (f"t.{partition_col} IN ({', '.join(repr(m) for m in months)}) AND "
                 + " AND ".join(f"t.{k} = s.{k}" for k in [partition_col, *keys]))
    (DeltaTable(path(table))
        .merge(src, predicate=predicate, source_alias="s", target_alias="t")
        .when_matched_update_all()
        .when_not_matched_insert_all()
        .execute())


def overwrite_months(df, table, months):
    """Equivalent of .option('replaceWhere', "pickup_month IN (...)")."""
    data = to_arrow(df)
    if not exists(table):
        write_deltalake(path(table), data, partition_by=["pickup_month"])
    else:
        cond = "pickup_month IN (" + ", ".join(repr(m) for m in months) + ")"
        write_deltalake(path(table), data, mode="overwrite", predicate=cond)


def log_batch(spark, layer, batch_id, rows_in, rows_written, rows_rejected=0):
    df = spark.createDataFrame([(layer, batch_id, rows_in, rows_written, rows_rejected)],
                               "layer string, batch_id string, rows_in long, rows_written long, rows_rejected long")
    append(df.withColumn("processed_at", F.current_timestamp()), "ops.ingestion_log")


def processed_batches(spark, layer):
    if not exists("ops.ingestion_log"):
        return set()
    return {r.batch_id for r in read(spark, "ops.ingestion_log").filter(F.col("layer") == layer).collect()}


# --------------------------------------------------------------------------- #
# Layers (mirror notebooks 03, 04, 05)
# --------------------------------------------------------------------------- #
def run_bronze(spark):
    done = processed_batches(spark, "bronze")
    for f in sorted(glob.glob(os.path.join(LANDING, "yellow_tripdata_*.parquet"))):
        name = os.path.basename(f)
        batch_id = T.make_batch_id(name, os.path.getmtime(f) * 1000)
        if batch_id in done:
            continue
        df = T.add_ingest_metadata(spark.read.parquet(f), name, batch_id)
        n = df.count()
        append(df, "bronze.yellow_trips", partition_by=["_source_month"])
        log_batch(spark, "bronze", batch_id, n, n)
        print(f"  bronze  {batch_id}: {n:,} rows")
    zones = spark.read.option("header", True).option("inferSchema", True).csv(os.path.join(LANDING, "taxi_zone_lookup.csv"))
    write_deltalake(path("bronze.taxi_zones"), to_arrow(zones), mode="overwrite")


def run_silver(spark):
    bronze_all = read(spark, "bronze.yellow_trips")
    pending = sorted({r._batch_id for r in bronze_all.select("_batch_id").distinct().collect()}
                     - processed_batches(spark, "silver"))
    zones = read(spark, "bronze.taxi_zones")
    affected = set()
    for batch_id in pending:
        bronze = bronze_all.filter(F.col("_batch_id") == batch_id)
        clean, rejected = T.build_silver(bronze, zones)
        clean = clean.cache()
        rows_in, n_clean, n_rej = bronze.count(), clean.count(), rejected.count()
        months = [r.pickup_month for r in clean.select("pickup_month").distinct().collect()]
        # Delta CHECK constraints are enforced by Databricks; assert them here instead.
        for name, rule in SILVER_CONSTRAINTS.items():
            assert clean.filter(f"NOT ({rule})").count() == 0, f"constraint {name} violated"
        merge_upsert(clean, "silver.yellow_trips", keys=["trip_id"], partition_col="pickup_month")
        if n_rej:
            append(rejected, "silver.yellow_trips_rejected")
        log_batch(spark, "silver", batch_id, rows_in, n_clean, n_rej)
        affected.update(months)
        clean.unpersist()
        print(f"  silver  {batch_id}: in={rows_in:,} clean={n_clean:,} rejected={n_rej:,} "
              f"duplicates={rows_in - n_clean - n_rej:,}")
    return sorted(affected)


def run_gold(spark, months):
    if not months:
        print("  gold    nothing changed")
        return
    silver = read(spark, "silver.yellow_trips").filter(F.col("pickup_month").isin(months))
    for name, build in T.GOLD_BUILDERS.items():
        overwrite_months(build(silver), f"gold.{name}", months)
    print(f"  gold    refreshed {list(T.GOLD_BUILDERS)} for {months}")


def get_spark():
    # PySpark converts plain Python/pandas datetimes using the machine's timezone.
    # Pin everything to UTC so results are identical on any laptop (and match Databricks).
    os.environ["TZ"] = "UTC"
    time.tzset()
    return (SparkSession.builder.master("local[2]").appName("nyc-taxi-local")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", "8")
            .config("spark.driver.memory", "4g")
            # write real microsecond timestamps (not legacy INT96) so delta-rs reads them
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            # keep partition values like '2024-01' as strings when reading back
            .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false")
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            .getOrCreate())


def run_pipeline(spark):
    run_bronze(spark)
    months = run_silver(spark)
    run_gold(spark, months)
    return months


if __name__ == "__main__":
    spark = get_spark()
    spark.sparkContext.setLogLevel("ERROR")
    run_pipeline(spark)
    for t in ["silver.yellow_trips", "gold.hourly_demand", "gold.daily_fares", "gold.zone_daily"]:
        print(f"{t:28s} {read(spark, t).count():>8,} rows")
