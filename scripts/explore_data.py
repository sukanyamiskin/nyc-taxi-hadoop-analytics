"""
Phase 2: take a first look at the taxi data stored in HDFS.

Run it with:   .venv/bin/python scripts/explore_data.py
(Hadoop must be running.)

How it works: `hdfs dfs -cat` streams each file out of HDFS, and pyarrow
reads the Parquet format.
"""
import io
import subprocess

import pandas as pd
import pyarrow.parquet as pq

HDFS_DIR = "/taxi/raw/trips"


def hdfs(*args):
    """Run an `hdfs dfs` command and return its raw output (bytes)."""
    return subprocess.run(["hdfs", "dfs", *args], capture_output=True, check=True).stdout


# 1. List the files in HDFS
files = [line.split()[-1] for line in hdfs("-ls", HDFS_DIR).decode().splitlines()
         if line.endswith(".parquet")]

# 2. Count the rows in each file (Parquet stores the count in its header, so this is quick)
total = 0
print("Rows per month:")
for f in files:
    rows = pq.ParquetFile(io.BytesIO(hdfs("-cat", f))).metadata.num_rows
    total += rows
    print(f"  {f.split('/')[-1]:35s} {rows:>12,}")
print(f"  {'TOTAL':35s} {total:>12,}\n")

# 3. Load one month into a table and look at it
jan = pd.read_parquet(io.BytesIO(hdfs("-cat", files[0])))
print(f"Columns ({len(jan.columns)}):", ", ".join(jan.columns), "\n")

pd.set_option("display.width", 200)
pd.set_option("display.max_columns", 8)
print("First 3 rides:")
print(jan[["tpep_pickup_datetime", "trip_distance", "PULocationID",
           "DOLocationID", "fare_amount", "tip_amount", "total_amount"]].head(3), "\n")

# 4. Spot the dirty data, which we'll clean in Phase 4
print("Data quality problems in January:")
print(f"  negative fares:          {(jan.fare_amount < 0).sum():>9,}")
print(f"  zero-distance trips:     {(jan.trip_distance == 0).sum():>9,}")
print(f"  missing passenger count: {jan.passenger_count.isna().sum():>9,}")
outside = ~jan.tpep_pickup_datetime.between("2024-01-01", "2024-02-01")
print(f"  pickup not in January:   {outside.sum():>9,}")
