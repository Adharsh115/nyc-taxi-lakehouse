# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Land raw files in the Volume
# MAGIC
# MAGIC Downloads the monthly TLC Parquet files and the taxi-zone lookup CSV into
# MAGIC `/Volumes/<catalog>/bronze/landing/`.
# MAGIC
# MAGIC **Databricks Free Edition** only allows outbound internet to a short list of trusted
# MAGIC domains, so the download may be blocked. If it is, download the files on your laptop from
# MAGIC https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page and upload them in
# MAGIC **Catalog → workspace → bronze → landing → Upload to this volume**. This notebook then
# MAGIC just confirms they are there.

# COMMAND ----------

# MAGIC %run ./00_common

# COMMAND ----------

import os
import shutil
import tempfile
import urllib.request

BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
ZONES_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
AUTO = MONTHS_PARAM.lower() == "auto"
months = resolve_months(MONTHS_PARAM)


def try_download(url, dest):
    if os.path.exists(dest):
        print(f"already landed  {os.path.basename(dest)}")
        return True
    try:
        with tempfile.NamedTemporaryFile(delete=False) as tmp:
            with urllib.request.urlopen(url, timeout=120) as resp:
                shutil.copyfileobj(resp, tmp)
        shutil.copy(tmp.name, dest)  # write to the Volume in one go
        os.remove(tmp.name)
        print(f"downloaded      {os.path.basename(dest)}")
        return True
    except Exception as e:  # blocked network, 404 for a month not yet published, ...
        print(f"could not fetch {url}: {e}")
        return False


missing = []
for m in months:
    name = f"yellow_tripdata_{m}.parquet"
    if not try_download(f"{BASE_URL}/{name}", f"{LANDING}/{name}"):
        missing.append(name)
if not try_download(ZONES_URL, f"{LANDING}/taxi_zone_lookup.csv"):
    missing.append("taxi_zone_lookup.csv")

# COMMAND ----------

# In 'auto' mode a not-yet-published month is normal, so only the zone file is required.
required_missing = [f for f in missing if f == "taxi_zone_lookup.csv" or not AUTO]
if required_missing:
    raise FileNotFoundError(
        "Upload these files to " + LANDING + " and re-run: " + ", ".join(required_missing)
    )

display(dbutils.fs.ls(LANDING))
