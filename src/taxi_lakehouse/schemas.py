"""Canonical schemas for the NYC TLC yellow taxi data.

The TLC publishes one Parquet file per month. Column names and types have
drifted over the years (e.g. `Airport_fee` vs `airport_fee`, passenger_count
as double in some years and bigint in others). Silver therefore never trusts
the raw types: it maps every raw column onto this one explicit schema.
"""
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# raw TLC column name (lower-cased)  ->  (clean silver name, Spark type)
YELLOW_COLUMN_MAP = {
    "vendorid": ("vendor_id", IntegerType()),
    "tpep_pickup_datetime": ("pickup_ts", TimestampType()),
    "tpep_dropoff_datetime": ("dropoff_ts", TimestampType()),
    "passenger_count": ("passenger_count", IntegerType()),
    "trip_distance": ("trip_distance", DoubleType()),
    "ratecodeid": ("rate_code_id", IntegerType()),
    "store_and_fwd_flag": ("store_and_fwd_flag", StringType()),
    "pulocationid": ("pu_location_id", IntegerType()),
    "dolocationid": ("do_location_id", IntegerType()),
    "payment_type": ("payment_type", IntegerType()),
    "fare_amount": ("fare_amount", DoubleType()),
    "extra": ("extra", DoubleType()),
    "mta_tax": ("mta_tax", DoubleType()),
    "tip_amount": ("tip_amount", DoubleType()),
    "tolls_amount": ("tolls_amount", DoubleType()),
    "improvement_surcharge": ("improvement_surcharge", DoubleType()),
    "total_amount": ("total_amount", DoubleType()),
    "congestion_surcharge": ("congestion_surcharge", DoubleType()),
    "airport_fee": ("airport_fee", DoubleType()),
}

# The schema a raw TLC yellow file has (used to generate sample data / docs).
RAW_YELLOW_SCHEMA = StructType(
    [
        StructField("VendorID", IntegerType()),
        StructField("tpep_pickup_datetime", TimestampType()),
        StructField("tpep_dropoff_datetime", TimestampType()),
        StructField("passenger_count", DoubleType()),  # double in 2023+ files
        StructField("trip_distance", DoubleType()),
        StructField("RatecodeID", DoubleType()),
        StructField("store_and_fwd_flag", StringType()),
        StructField("PULocationID", IntegerType()),
        StructField("DOLocationID", IntegerType()),
        StructField("payment_type", LongType()),
        StructField("fare_amount", DoubleType()),
        StructField("extra", DoubleType()),
        StructField("mta_tax", DoubleType()),
        StructField("tip_amount", DoubleType()),
        StructField("tolls_amount", DoubleType()),
        StructField("improvement_surcharge", DoubleType()),
        StructField("total_amount", DoubleType()),
        StructField("congestion_surcharge", DoubleType()),
        StructField("Airport_fee", DoubleType()),
    ]
)

ZONE_SCHEMA = StructType(
    [
        StructField("LocationID", IntegerType()),
        StructField("Borough", StringType()),
        StructField("Zone", StringType()),
        StructField("service_zone", StringType()),
    ]
)

# Explicit DDL for the Silver table. Creating the table up front (instead of
# letting the first write infer it) means Delta rejects any later write whose
# columns or types do not match: that is Delta's schema enforcement.
SILVER_TRIPS_DDL = """
    trip_id               STRING NOT NULL,
    vendor_id             INT,
    pickup_ts             TIMESTAMP,
    dropoff_ts            TIMESTAMP,
    pickup_date           DATE,
    pickup_month          STRING,
    pickup_hour           INT,
    pickup_day_of_week    STRING,
    trip_duration_min     DOUBLE,
    passenger_count       INT,
    trip_distance         DOUBLE,
    rate_code_id          INT,
    store_and_fwd_flag    STRING,
    pu_location_id        INT,
    pickup_borough        STRING,
    pickup_zone           STRING,
    do_location_id        INT,
    dropoff_borough       STRING,
    dropoff_zone          STRING,
    payment_type          INT,
    payment_type_desc     STRING,
    fare_amount           DOUBLE,
    extra                 DOUBLE,
    mta_tax               DOUBLE,
    tip_amount            DOUBLE,
    tolls_amount          DOUBLE,
    improvement_surcharge DOUBLE,
    congestion_surcharge  DOUBLE,
    airport_fee           DOUBLE,
    total_amount          DOUBLE,
    _batch_id             STRING,
    _source_file          STRING,
    _ingested_at          TIMESTAMP
"""

# Delta CHECK constraints: the table itself refuses rows that break them,
# even if a future bug lets bad data slip past the PySpark filters.
SILVER_CONSTRAINTS = {
    "positive_distance": "trip_distance > 0",
    "non_negative_fare": "fare_amount >= 0",
    "dropoff_after_pickup": "dropoff_ts > pickup_ts",
}

PAYMENT_TYPES = {
    0: "Flex Fare",
    1: "Credit card",
    2: "Cash",
    3: "No charge",
    4: "Dispute",
    5: "Unknown",
    6: "Voided trip",
}

# Columns that together identify one physical trip. The TLC data has no
# trip id, so Silver builds one by hashing these. It is the MERGE key.
# Money columns are deliberately NOT part of the key: if the TLC re-publishes
# a month with corrected fares, the same trip must get the same id so MERGE
# UPDATES it instead of inserting a second copy.
TRIP_KEY_COLUMNS = [
    "vendor_id",
    "pickup_ts",
    "dropoff_ts",
    "pu_location_id",
    "do_location_id",
]
