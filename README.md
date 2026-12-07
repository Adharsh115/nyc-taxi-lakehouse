# NYC Taxi Trips Lakehouse

**Databricks · PySpark · Delta Lake · Spark SQL**

A Medallion (Bronze → Silver → Gold) lakehouse on Databricks that ingests monthly
[NYC TLC yellow taxi trip](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
Parquet files into Delta Lake tables, cleans them with PySpark, loads new months
incrementally with Delta `MERGE`, and publishes Gold tables for hourly demand,
average fares and the busiest pickup zones. Runs as a scheduled Databricks Job.

```
 TLC Parquet files ──► Volume  /Volumes/<catalog>/bronze/landing
                          │
                ┌─────────▼─────────┐  raw rows + lineage columns,
  BRONZE        │ bronze.yellow_trips│  append-only, one batch per file version
                └─────────┬─────────┘
                          │ enforce schema · validate · dedupe · join zones
                ┌─────────▼─────────┐        ┌──────────────────────────────┐
  SILVER        │ silver.yellow_trips│──────► silver.yellow_trips_rejected   │
                │  MERGE on trip_id  │ bad    │ (quarantine, with reason)     │
                │  PARTITIONED BY    │ rows   └──────────────────────────────┘
                │  pickup_month      │
                └─────────┬─────────┘
                          │ aggregate changed months only (replaceWhere)
  GOLD     hourly_demand · daily_fares · zone_daily · busiest_zones_monthly (view)
```

## What it does

| Step | How |
|---|---|
| **Ingest** | Monthly Parquet files land in a Unity Catalog Volume. Bronze loads each *file version* once (`name@modificationTime`), tracked in `ops.ingestion_log`. |
| **Schema enforcement** | Raw columns are mapped case-insensitively onto one explicit schema and cast (TLC types drift between years). Silver is created with explicit DDL, so Delta rejects mismatched writes. |
| **Data quality** | Rows with zero/negative distance, distance over 100 miles (odometer glitches), negative fares, dropoff ≤ pickup, trips > 6 h, or a pickup outside the file's month go to a quarantine table with a `reject_reason`. Delta `CHECK` constraints back this up at the table level. |
| **De-duplication** | Deterministic `trip_id` = SHA-256 of vendor, pickup/dropoff time and pickup/dropoff zone. One row per id survives. |
| **Enrichment** | Broadcast join with the 265-row taxi-zone lookup for pickup/dropoff zone and borough. |
| **Incremental load** | `DeltaTable.merge` on `trip_id`, with the month in the condition for partition pruning. Re-runs change nothing; a corrected re-published file updates existing trips. |
| **Gold** | Rebuilt only for months that changed, swapped in atomically with `replaceWhere`. |
| **Orchestration** | A five-task Databricks Job (`setup → ingest_raw → bronze → silver → gold`) defined as an Asset Bundle, scheduled monthly on serverless compute. Silver passes changed months to Gold via task values. |

## Repo layout

```
src/taxi_lakehouse/   schemas.py, transforms.py  ← all PySpark logic (pure functions, unit-tested)
notebooks/            00_common … 06_analysis    ← Databricks notebooks (source format)
resources/            nyc_taxi_job.yml           ← the Databricks Job
databricks.yml                                   ← Asset Bundle config
local/                make_sample_data.py, run_local.py  ← run the pipeline on a laptop
tests/                unit tests + incremental scenario test
```

## Results on real data (Jan–Mar 2024)

Run on the three 2024 Q1 yellow taxi files from the TLC (**9,554,778 raw trips**).

![Pickups by hour of day](docs/hourly_demand.png)

**Data quality.** Every raw row is accounted for: 9,554,778 in = **9,206,714 clean** + **348,047 rejected (3.6%)** + **17 exact duplicates**.

| Reject reason | Rows | What it usually is |
|---|---:|---|
| `zero_or_negative_distance` | 213,244 | Meter started and cancelled, GPS failure |
| `negative_fare` | 126,024 | Refunds and voided trips recorded as negative amounts |
| `trip_too_long` (> 6 h) | 5,435 | Meter left running |
| `dropoff_before_pickup` | 2,801 | Device clock errors |
| `implausible_distance` (> 100 mi) | 251 | Odometer glitches, up to a 312,722-mile "trip" |
| `negative_total` | 239 | Adjustments |
| `pickup_outside_file_month` | 53 | Stray dates, including trips stamped 2009 |

The `implausible_distance` rule was added after the first run on real data surfaced the 312,722-mile trip;
the synthetic test data had not contained that defect.

**Findings (from the Gold tables)**

| Month | Clean trips | Avg fare | Revenue (total_amount) |
|---|---:|---:|---:|
| 2024-01 | 2,868,171 | $18.49 | $78.4M |
| 2024-02 | 2,900,000 | $18.41 | $79.0M |
| 2024-03 | 3,438,543 | $19.15 | $95.8M |

- **Busiest pickup zones:** Midtown Center (441,846 trips), Upper East Side South (429,826), JFK Airport (408,342).
  JFK trips bring in **$81.87** per trip vs ~$20–25 for Manhattan zones.
- **Peak hour:** 18:00, with 666,745 trips, 13× the 04:00 low. Early-morning trips have the highest average fares ($27.01 at 05:00), consistent with airport runs.
- **Payment:** 7.19M card trips average a **$4.20** tip; cash tips are not recorded in the data, so cash shows $0.00.
- **Busiest weekday:** Thursday (~114,700 trips/day); quietest: Monday (~84,100).
- **Daylight saving time** is visible in the data: 10 March 2024 has no 02:00 hour, so `hourly_demand` has 2,183 rows rather than 91 × 24 = 2,184.

**Incremental loading, verified:** loading January and February, then adding March, processed only March
(MERGE inserted 3,438,543 rows into the March partition and left the other months untouched). Re-running with no new files
changed nothing.

## Run it on Databricks (Free Edition works)

1. **Workspace → Create → Git folder**, paste this repo's URL.
2. Open `notebooks/01_setup` and run it (creates `bronze`, `silver`, `gold`, `ops` schemas in catalog `workspace`, plus the landing Volume).
3. Run `notebooks/02_ingest_raw`. If the download is blocked (Free Edition restricts outbound internet), download
   `yellow_tripdata_2024-01.parquet` … `2024-03.parquet` and `taxi_zone_lookup.csv` from the TLC site and upload them via
   **Catalog → workspace → bronze → landing → Upload to this volume**.
4. Run `03_bronze`, `04_silver`, `05_gold`, then explore with `06_analysis`.
5. **Schedule:** Jobs & Pipelines → Create job → add the five notebooks as tasks in order, or deploy the bundle:
   `databricks bundle deploy && databricks bundle run nyc_taxi_lakehouse`.

## Run it locally

```bash
pip install -r requirements-dev.txt          # needs Java 17+
python local/make_sample_data.py 2024-01 2024-02
python local/run_local.py                    # Bronze → Silver → Gold
python local/make_sample_data.py 2024-03
python local/run_local.py                    # only March is processed
pytest                                       # 7 tests
```

The local runner uses the same `src/` code and MERGE keys; storage goes through the
[`deltalake`](https://delta-io.github.io/delta-rs/) package (same Delta format) instead of Spark's Delta integration.

`make_sample_data.py` makes small synthetic files for the tests; for real results, drop the TLC files
(`yellow_tripdata_2024-01.parquet`, … and `taxi_zone_lookup.csv`) into `local/data/landing/` and run `python local/run_local.py`.
Three real months take about 3 minutes on a 2-core machine with 8 GB RAM.
