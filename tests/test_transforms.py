"""Unit tests: each Silver/Gold rule on a handful of hand-written rows."""
from datetime import datetime as dt

from pyspark.sql import functions as F

from taxi_lakehouse import transforms as T

RAW_COLS = ("VendorID int, tpep_pickup_datetime timestamp, tpep_dropoff_datetime timestamp, "
            "passenger_count double, trip_distance double, PULocationID int, DOLocationID int, "
            "payment_type long, fare_amount double, tip_amount double, total_amount double, "
            "Airport_fee double")


def raw(spark, rows, month="2024-01"):
    df = spark.createDataFrame(rows, RAW_COLS)
    return T.add_ingest_metadata(df, f"yellow_tripdata_{month}.parquet", f"b-{month}")


def trip(pickup="2024-01-10 08:00:00", minutes=15, dist=2.0, fare=12.0, total=16.0, pu=161, do=237, vendor=2):
    p = dt.fromisoformat(pickup)
    d = dt.fromtimestamp(p.timestamp() + minutes * 60)
    return (vendor, p, d, 1.0, dist, pu, do, 1, fare, 2.0, total, 0.0)


ZONES = [(161, "Manhattan", "Midtown Center", "Yellow Zone"), (237, "Manhattan", "Upper East Side South", "Yellow Zone")]


def zones(spark):
    return spark.createDataFrame(ZONES, "LocationID int, Borough string, Zone string, service_zone string")


def test_enforce_schema_renames_and_casts(spark):
    df = T.enforce_schema(raw(spark, [trip()]))
    types = dict(df.dtypes)
    assert types["passenger_count"] == "int"         # double -> int
    assert types["airport_fee"] == "double"          # Airport_fee matched case-insensitively
    assert types["rate_code_id"] == "int"            # missing column added as NULL
    assert df.first().rate_code_id is None
    assert "VendorID" not in df.columns and "vendor_id" in df.columns


def test_reject_reasons(spark):
    rows = [
        trip(),                                     # valid
        trip(dist=0.0),                             # zero distance
        trip(dist=312722.3),                        # odometer glitch seen in real data
        trip(fare=-5.0, total=-8.0),                # refund / negative fare
        trip(minutes=-5),                           # dropoff before pickup
        trip(minutes=60 * 8),                       # 8-hour trip
        trip(pickup="2023-12-31 23:50:00"),         # wrong month for this file
    ]
    df = T.add_reject_reason(T.enforce_schema(raw(spark, rows)))
    reasons = [r.reject_reason for r in df.collect()]
    assert reasons == [None, "zero_or_negative_distance", "implausible_distance", "negative_fare",
                       "dropoff_before_pickup", "trip_too_long", "pickup_outside_file_month"]


def test_trip_id_is_deterministic_and_ignores_money(spark):
    a = T.add_trip_id(T.enforce_schema(raw(spark, [trip(fare=12.0)]))).first().trip_id
    b = T.add_trip_id(T.enforce_schema(raw(spark, [trip(fare=12.0)]))).first().trip_id
    corrected = T.add_trip_id(T.enforce_schema(raw(spark, [trip(fare=13.5)]))).first().trip_id
    other = T.add_trip_id(T.enforce_schema(raw(spark, [trip(pu=237)]))).first().trip_id
    assert a == b == corrected      # a fare correction keeps the same id -> MERGE updates
    assert a != other               # a different trip gets a different id


def test_build_silver_dedupes_and_joins_zones(spark):
    rows = [trip(), trip(), trip(pickup="2024-01-11 09:00:00", pu=999), trip(dist=0.0)]
    clean, rejected = T.build_silver(raw(spark, rows), zones(spark))
    assert clean.count() == 2                       # the exact duplicate collapsed
    assert rejected.count() == 1
    by_zone = {r.pu_location_id: r.pickup_zone for r in clean.collect()}
    assert by_zone == {161: "Midtown Center", 999: "Unknown"}   # left join keeps unknown zone
    assert clean.columns == T.SILVER_COLUMNS
    assert clean.select(F.countDistinct("trip_id")).first()[0] == clean.count()


def test_gold_hourly_demand(spark):
    rows = [trip("2024-01-10 08:05:00", fare=10.0), trip("2024-01-10 08:40:00", fare=20.0),
            trip("2024-01-10 17:00:00", fare=30.0)]
    clean, _ = T.build_silver(raw(spark, rows), zones(spark))
    out = {r.pickup_hour: r for r in T.gold_hourly_demand(clean).collect()}
    assert out[8].trips == 2 and out[8].avg_fare == 15.0
    assert out[17].trips == 1 and out[17].avg_fare == 30.0


def test_gold_zone_rank(spark):
    rows = [trip(pickup=f"2024-01-10 0{h}:00:00", pu=161) for h in range(3)] + [trip(pu=237)]
    clean, _ = T.build_silver(raw(spark, rows), zones(spark))
    ranks = {r.pickup_zone: r.rank_in_day for r in T.gold_zone_daily(clean).collect()}
    assert ranks == {"Midtown Center": 1, "Upper East Side South": 2}
