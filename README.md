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
| **Data quality** | Rows with zero/negative distance, negative fares, dropoff ≤ pickup, trips > 6 h, or a pickup outside the file's month go to a quarantine table with a `reject_reason`. Delta `CHECK` constraints back this up at the table level. |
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
`make_sample_data.py` generates **synthetic** files with the real TLC schema and realistic defects for testing.

Sample local run (3 synthetic months, 30k trips each):

```
silver  yellow_tripdata_2024-01.parquet: in=30,300 clean=29,670 rejected=334 duplicates=296
silver  yellow_tripdata_2024-03.parquet: in=30,300 clean=29,670 rejected=331 duplicates=299
gold    refreshed ['hourly_demand', 'daily_fares', 'zone_daily'] for ['2024-03']
re-run: gold nothing changed   (silver still 89,012 rows)
```
