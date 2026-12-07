"""Pure PySpark transformations for every layer of the lakehouse.

Nothing in this file reads or writes tables. Each function takes a DataFrame
and returns a DataFrame, which makes the logic easy to unit-test locally and
reuse unchanged in the Databricks notebooks.
"""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from .schemas import PAYMENT_TYPES, TRIP_KEY_COLUMNS, YELLOW_COLUMN_MAP

MAX_TRIP_HOURS = 6  # longer than this is almost certainly a meter left running
# Real 2024 data contains odometer glitches such as a 312,722-mile "trip".
# Newark airport is ~20 miles from Manhattan, so 100 miles is a generous cap.
MAX_TRIP_MILES = 100


# --------------------------------------------------------------------------- #
# Bronze
# --------------------------------------------------------------------------- #
def make_batch_id(file_name: str, modified_ms: int) -> str:
    """One batch = one version of one file. A re-published file gets a new id."""
    return f"{file_name}@{int(modified_ms)}"


def add_ingest_metadata(df: DataFrame, source_file: str, batch_id: str) -> DataFrame:
    """Tag raw rows with where and when they came from (lineage columns).

    `_source_month` is parsed from the TLC file name, e.g.
    yellow_tripdata_2024-03.parquet -> '2024-03'.
    """
    file_name = source_file.rstrip("/").split("/")[-1]
    return (
        df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_source_month", F.regexp_extract(F.lit(file_name), r"(\d{4}-\d{2})", 1))
        .withColumn("_ingested_at", F.current_timestamp())
    )


# --------------------------------------------------------------------------- #
# Silver
# --------------------------------------------------------------------------- #
def enforce_schema(df: DataFrame) -> DataFrame:
    """Map raw columns onto the canonical schema.

    * matches raw names case-insensitively (Airport_fee == airport_fee)
    * casts every column to the expected type
    * adds expected columns that are missing as NULL
    * drops columns we do not know about (lineage columns are kept)
    """
    lower_to_actual = {c.lower(): c for c in df.columns}
    selected = []
    for raw_name, (clean_name, dtype) in YELLOW_COLUMN_MAP.items():
        if raw_name in lower_to_actual:
            col = F.col(f"`{lower_to_actual[raw_name]}`").cast(dtype)
        else:
            col = F.lit(None).cast(dtype)
        selected.append(col.alias(clean_name))
    lineage = [F.col(c) for c in ("_batch_id", "_source_file", "_source_month", "_ingested_at") if c in df.columns]
    return df.select(*selected, *lineage)


def add_reject_reason(df: DataFrame) -> DataFrame:
    """Label each row with the FIRST data-quality rule it breaks (NULL = valid).

    Labelling instead of silently filtering lets us keep bad rows in a
    quarantine table and report how many rows each rule removed.
    """
    duration_hours = (F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 3600
    pickup_month = F.date_format("pickup_ts", "yyyy-MM")
    reason = (
        F.when(F.col("pickup_ts").isNull() | F.col("dropoff_ts").isNull(), "missing_timestamp")
        .when(F.col("dropoff_ts") <= F.col("pickup_ts"), "dropoff_before_pickup")
        .when(duration_hours > MAX_TRIP_HOURS, "trip_too_long")
        .when(F.col("trip_distance").isNull() | (F.col("trip_distance") <= 0), "zero_or_negative_distance")
        .when(F.col("trip_distance") > MAX_TRIP_MILES, "implausible_distance")
        .when(F.col("fare_amount").isNull() | (F.col("fare_amount") < 0), "negative_fare")
        .when(F.col("total_amount") < 0, "negative_total")
        .when(
            F.col("_source_month").isNotNull() & (pickup_month != F.col("_source_month")),
            "pickup_outside_file_month",
        )
    )
    return df.withColumn("reject_reason", reason)


def add_trip_id(df: DataFrame) -> DataFrame:
    """Deterministic surrogate key: same trip -> same id, on every run.

    This is what makes the MERGE idempotent. Re-loading a file produces the
    same trip_ids, so MERGE updates existing rows instead of inserting copies.
    """
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in TRIP_KEY_COLUMNS]
    return df.withColumn("trip_id", F.sha2(F.concat_ws("|", *parts), 256))


def deduplicate(df: DataFrame) -> DataFrame:
    """Keep one row per trip_id (the most recently ingested one).

    MERGE fails if two source rows match the same target row, so the batch
    must be unique on the key before it reaches MERGE.
    """
    w = Window.partitionBy("trip_id").orderBy(F.col("_ingested_at").desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def add_derived_columns(df: DataFrame) -> DataFrame:
    payment = F.create_map(*[x for k, v in PAYMENT_TYPES.items() for x in (F.lit(k), F.lit(v))])
    return (
        df.withColumn("pickup_date", F.to_date("pickup_ts"))
        .withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .withColumn("pickup_day_of_week", F.date_format("pickup_ts", "E"))
        .withColumn(
            "trip_duration_min",
            F.round((F.col("dropoff_ts").cast("long") - F.col("pickup_ts").cast("long")) / 60, 2),
        )
        .withColumn("payment_type_desc", F.coalesce(payment[F.col("payment_type")], F.lit("Unknown")))
    )


def join_zones(trips: DataFrame, zones: DataFrame) -> DataFrame:
    """Attach pickup and dropoff zone names.

    The zone table has ~265 rows, so it is broadcast to every executor and the
    big trips table never has to shuffle. LEFT joins keep trips whose zone id
    is unknown instead of silently dropping them.
    """
    z = zones.select(
        F.col("LocationID").cast("int").alias("location_id"),
        F.col("Borough").alias("borough"),
        F.col("Zone").alias("zone"),
    )
    pu = z.select(
        F.col("location_id").alias("pu_location_id"),
        F.col("borough").alias("pickup_borough"),
        F.col("zone").alias("pickup_zone"),
    )
    do = z.select(
        F.col("location_id").alias("do_location_id"),
        F.col("borough").alias("dropoff_borough"),
        F.col("zone").alias("dropoff_zone"),
    )
    return (
        trips.join(F.broadcast(pu), "pu_location_id", "left")
        .join(F.broadcast(do), "do_location_id", "left")
        .fillna({"pickup_zone": "Unknown", "pickup_borough": "Unknown",
                 "dropoff_zone": "Unknown", "dropoff_borough": "Unknown"})
    )


SILVER_COLUMNS = [
    "trip_id", "vendor_id", "pickup_ts", "dropoff_ts", "pickup_date", "pickup_month",
    "pickup_hour", "pickup_day_of_week", "trip_duration_min", "passenger_count",
    "trip_distance", "rate_code_id", "store_and_fwd_flag",
    "pu_location_id", "pickup_borough", "pickup_zone",
    "do_location_id", "dropoff_borough", "dropoff_zone",
    "payment_type", "payment_type_desc", "fare_amount", "extra", "mta_tax",
    "tip_amount", "tolls_amount", "improvement_surcharge", "congestion_surcharge",
    "airport_fee", "total_amount", "_batch_id", "_source_file", "_ingested_at",
]


def build_silver(bronze: DataFrame, zones: DataFrame):
    """Bronze rows -> (clean silver rows, rejected rows)."""
    typed = add_reject_reason(enforce_schema(bronze))
    rejected = typed.filter(F.col("reject_reason").isNotNull())
    valid = typed.filter(F.col("reject_reason").isNull()).drop("reject_reason")
    clean = add_derived_columns(join_zones(deduplicate(add_trip_id(valid)), zones))
    return clean.select(*SILVER_COLUMNS), rejected


# --------------------------------------------------------------------------- #
# Gold
# --------------------------------------------------------------------------- #
def gold_hourly_demand(silver: DataFrame) -> DataFrame:
    """Trips and fares for every hour of every day."""
    return (
        silver.groupBy("pickup_month", "pickup_date", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("total_amount"), 2).alias("avg_total_amount"),
            F.round(F.avg("trip_distance"), 2).alias("avg_distance_miles"),
            F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
    )


def gold_daily_fares(silver: DataFrame) -> DataFrame:
    """Average fare metrics per day and payment type."""
    tip_pct = F.when(F.col("fare_amount") > 0, F.col("tip_amount") / F.col("fare_amount") * 100)
    return (
        silver.groupBy("pickup_month", "pickup_date", "payment_type_desc")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.avg("tip_amount"), 2).alias("avg_tip"),
            F.round(F.avg(tip_pct), 2).alias("avg_tip_pct"),
            F.round(F.sum("fare_amount") / F.sum("trip_distance"), 2).alias("fare_per_mile"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
    )


def gold_zone_daily(silver: DataFrame) -> DataFrame:
    """Pickups per zone per day, ranked within the day (1 = busiest)."""
    agg = (
        silver.groupBy("pickup_month", "pickup_date", "pickup_borough", "pickup_zone")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
            F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        )
    )
    w = Window.partitionBy("pickup_date").orderBy(F.col("trips").desc(), F.col("pickup_zone"))
    return agg.withColumn("rank_in_day", F.row_number().over(w))


GOLD_BUILDERS = {
    "hourly_demand": gold_hourly_demand,
    "daily_fares": gold_daily_fares,
    "zone_daily": gold_zone_daily,
}
