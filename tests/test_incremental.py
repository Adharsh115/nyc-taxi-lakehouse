"""Scenario test of the incremental pipeline (the part interviewers ask about).

1. load Jan + Feb
2. a new month (Mar) arrives -> only Mar is processed
3. run again with nothing new -> nothing changes (idempotent)
4. the TLC re-publishes Feb with corrected fares -> Silver UPDATES the trips
   (row count unchanged) and Gold for Feb is rebuilt
"""
import os
import time

import pytest
from pyspark.sql import functions as F

import make_sample_data as gen
import run_local as rl


@pytest.fixture()
def lake(tmp_path, monkeypatch):
    landing = tmp_path / "landing"
    landing.mkdir()
    monkeypatch.setattr(rl, "LANDING", str(landing))
    monkeypatch.setattr(rl, "WAREHOUSE", str(tmp_path / "warehouse"))
    gen.write_zones(str(landing))

    def land(month, rows=3000, fare_bump=0.0):
        df = gen.make_month(month, rows, seed=int(month.replace("-", "")))
        df["fare_amount"] = df["fare_amount"] + fare_bump
        f = landing / f"yellow_tripdata_{month}.parquet"
        df.to_parquet(f, index=False)
        t = time.time() + (100 if fare_bump else 0)   # make a re-delivery look newer
        os.utime(f, (t, t))

    return land


def count(spark, table, month=None):
    df = rl.read(spark, table)
    return df.filter(F.col("pickup_month") == month).count() if month else df.count()


def test_incremental_idempotent_and_redelivery(spark, lake):
    # 1. initial load
    lake("2024-01")
    lake("2024-02")
    assert rl.run_pipeline(spark) == ["2024-01", "2024-02"]
    jan, feb = count(spark, "silver.yellow_trips", "2024-01"), count(spark, "silver.yellow_trips", "2024-02")
    assert jan > 2800 and feb > 2800

    # 2. new month only
    lake("2024-03")
    assert rl.run_pipeline(spark) == ["2024-03"]
    assert count(spark, "silver.yellow_trips", "2024-01") == jan          # untouched

    # 3. idempotent re-run
    total = count(spark, "silver.yellow_trips")
    gold_rows = count(spark, "gold.hourly_demand")
    assert rl.run_pipeline(spark) == []
    assert count(spark, "silver.yellow_trips") == total
    assert count(spark, "gold.hourly_demand") == gold_rows

    # 4. corrected re-delivery of February: every fare +$1
    avg_before = rl.read(spark, "silver.yellow_trips").filter("pickup_month = '2024-02'") \
        .agg(F.avg("fare_amount")).first()[0]
    lake("2024-02", fare_bump=1.0)
    assert rl.run_pipeline(spark) == ["2024-02"]
    assert count(spark, "silver.yellow_trips", "2024-02") == feb          # updated, not duplicated
    avg_after = rl.read(spark, "silver.yellow_trips").filter("pickup_month = '2024-02'") \
        .agg(F.avg("fare_amount")).first()[0]
    assert avg_after == pytest.approx(avg_before + 1.0, abs=0.01)

    gold_feb = rl.read(spark, "gold.daily_fares").filter("pickup_month = '2024-02'")
    silver_feb_trips = count(spark, "silver.yellow_trips", "2024-02")
    assert gold_feb.agg(F.sum("trips")).first()[0] == silver_feb_trips     # gold rebuilt, consistent

    # bronze keeps both deliveries (history); the log shows every batch
    assert rl.read(spark, "bronze.yellow_trips").select("_batch_id").distinct().count() == 4
