"""Generate SAMPLE files shaped exactly like the TLC yellow taxi Parquet files.

For local testing only. The real files are on the TLC website; the Databricks
notebooks use those. The sample deliberately contains the problems the real
data has, so the Silver rules have something to catch:
duplicates, zero-distance trips, negative fares (refunds), trips whose pickup
is in a different month than the file, and dropoff-before-pickup.

    python local/make_sample_data.py 2024-01 2024-02 --rows 30000
"""
import argparse
import calendar
import os

import numpy as np
import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
LANDING = os.path.join(HERE, "data", "landing")

# A few real zone ids/names (so outputs read naturally); the rest are placeholders.
KNOWN_ZONES = {
    132: ("Queens", "JFK Airport", "Airports"),
    138: ("Queens", "LaGuardia Airport", "Airports"),
    161: ("Manhattan", "Midtown Center", "Yellow Zone"),
    162: ("Manhattan", "Midtown East", "Yellow Zone"),
    230: ("Manhattan", "Times Sq/Theatre District", "Yellow Zone"),
    236: ("Manhattan", "Upper East Side North", "Yellow Zone"),
    237: ("Manhattan", "Upper East Side South", "Yellow Zone"),
    186: ("Manhattan", "Penn Station/Madison Sq West", "Yellow Zone"),
    142: ("Manhattan", "Lincoln Square East", "Yellow Zone"),
    170: ("Manhattan", "Murray Hill", "Yellow Zone"),
    48: ("Manhattan", "Clinton East", "Yellow Zone"),
    68: ("Manhattan", "East Chelsea", "Boro Zone"),
    79: ("Manhattan", "East Village", "Yellow Zone"),
    264: ("Unknown", "N/A", "N/A"),
    265: ("N/A", "Outside of NYC", "N/A"),
}
BOROUGHS = ["Manhattan", "Brooklyn", "Queens", "Bronx", "Staten Island"]

# Relative demand by hour of day (quiet at 4-5am, peak early evening).
HOUR_WEIGHTS = np.array([3, 2, 1.5, 1, 0.8, 1, 2, 4, 5, 5, 5, 5.5,
                         6, 6, 6.5, 7, 7.5, 8, 8.5, 8, 7, 6.5, 5.5, 4.5])


def write_zones(landing=LANDING):
    rows = []
    for i in range(1, 266):
        b, z, s = KNOWN_ZONES.get(i, (BOROUGHS[i % 5], f"Sample Zone {i}", "Boro Zone"))
        rows.append((i, b, z, s))
    pd.DataFrame(rows, columns=["LocationID", "Borough", "Zone", "service_zone"]).to_csv(
        os.path.join(landing, "taxi_zone_lookup.csv"), index=False)


def make_month(month: str, n: int, seed: int) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    y, m = map(int, month.split("-"))
    days = calendar.monthrange(y, m)[1]

    day = rng.integers(0, days, n)
    hour = rng.choice(24, n, p=HOUR_WEIGHTS / HOUR_WEIGHTS.sum())
    secs = rng.integers(0, 3600, n)
    pickup = pd.Timestamp(f"{month}-01") + pd.to_timedelta(day, "D") + pd.to_timedelta(hour, "h") + pd.to_timedelta(secs, "s")

    hot = np.array(list(KNOWN_ZONES)[:13])
    pu = np.where(rng.random(n) < 0.6, rng.choice(hot, n), rng.integers(1, 264, n))
    do = np.where(rng.random(n) < 0.5, rng.choice(hot, n), rng.integers(1, 264, n))

    dist = np.round(rng.lognormal(0.6, 0.75, n), 2)
    dist = np.where(np.isin(pu, [132, 138]), dist + rng.uniform(8, 15, n), dist).round(2)
    minutes = np.clip(dist * rng.uniform(2.5, 5, n) + rng.normal(4, 2, n), 2, 180)
    dropoff = pickup + pd.to_timedelta(np.round(minutes * 60), "s")

    payment = rng.choice([1, 2, 3, 4], n, p=[0.78, 0.18, 0.02, 0.02])
    fare = np.round(3 + 2.5 * dist + 0.7 * minutes, 2)
    tip = np.where(payment == 1, np.round(fare * rng.uniform(0.1, 0.3, n), 2), 0.0)
    extra = np.where(np.isin(hour, [16, 17, 18, 19]), 2.5, 1.0)
    airport = np.where(np.isin(pu, [132, 138]), 1.75, 0.0)
    tolls = np.where(rng.random(n) < 0.05, 6.94, 0.0)
    total = np.round(fare + tip + extra + 0.5 + 1.0 + 2.5 + airport + tolls, 2)

    df = pd.DataFrame({
        "VendorID": rng.choice([1, 2], n).astype("int32"),
        "tpep_pickup_datetime": pickup.astype("datetime64[us]"),
        "tpep_dropoff_datetime": dropoff.astype("datetime64[us]"),
        "passenger_count": rng.choice([1.0, 1, 1, 2, 2, 3, 4, 5], n),
        "trip_distance": dist,
        "RatecodeID": np.where(np.isin(pu, [132]), 2.0, 1.0),
        "store_and_fwd_flag": rng.choice(["N", "Y"], n, p=[0.99, 0.01]),
        "PULocationID": pu.astype("int32"),
        "DOLocationID": do.astype("int32"),
        "payment_type": payment.astype("int64"),
        "fare_amount": fare, "extra": extra, "mta_tax": 0.5, "tip_amount": tip,
        "tolls_amount": tolls, "improvement_surcharge": 1.0, "total_amount": total,
        "congestion_surcharge": 2.5, "Airport_fee": airport,
    })

    # ---- inject the kinds of problems the real data has -------------------
    k = lambda p: rng.choice(n, int(n * p), replace=False)  # noqa: E731
    df.loc[k(0.005), "trip_distance"] = 0.0                       # zero distance
    neg = k(0.003)                                                # refunds: negative money
    for c in ["fare_amount", "extra", "mta_tax", "tip_amount", "total_amount"]:
        df.loc[neg, c] = -df.loc[neg, c].abs()
    bad = k(0.001)                                                # clock errors
    df.loc[bad, "tpep_dropoff_datetime"] = df.loc[bad, "tpep_pickup_datetime"] - pd.Timedelta(minutes=5)
    stray = k(0.002)                                              # wrong month / year
    df.loc[stray, ["tpep_pickup_datetime", "tpep_dropoff_datetime"]] -= pd.Timedelta(days=400)
    dups = df.sample(frac=0.01, random_state=seed)               # exact duplicate rows
    return pd.concat([df, dups]).sample(frac=1, random_state=seed).reset_index(drop=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("months", nargs="+")
    ap.add_argument("--rows", type=int, default=30000)
    ap.add_argument("--seed", type=int, default=None, help="change to simulate a re-published file")
    a = ap.parse_args()
    os.makedirs(LANDING, exist_ok=True)
    write_zones()
    for month in a.months:
        seed = a.seed if a.seed is not None else int(month.replace("-", ""))
        df = make_month(month, a.rows, seed)
        path = os.path.join(LANDING, f"yellow_tripdata_{month}.parquet")
        df.to_parquet(path, index=False)
        print(f"wrote {path}  ({len(df):,} rows)")


if __name__ == "__main__":
    main()
