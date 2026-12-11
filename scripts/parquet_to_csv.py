"""
Convert the monthly Parquet files to CSV text and stream them straight into HDFS.

Why: Hadoop Streaming (MapReduce with Python) reads input as plain text lines.

Run it with:   source scripts/env.sh && .venv/bin/python scripts/parquet_to_csv.py

Output in HDFS:  /taxi/csv/trips/2024-01.csv ... 2024-06.csv
Each line is one ride, with NO header row, in this column order:
  0 VendorID, 1 tpep_pickup_datetime, 2 tpep_dropoff_datetime, 3 passenger_count,
  4 trip_distance, 5 RatecodeID, 6 store_and_fwd_flag, 7 PULocationID, 8 DOLocationID,
  9 payment_type, 10 fare_amount, 11 extra, 12 mta_tax, 13 tip_amount, 14 tolls_amount,
  15 improvement_surcharge, 16 total_amount, 17 congestion_surcharge, 18 Airport_fee
"""
import glob
import os
import subprocess

import pyarrow.csv as pacsv
import pyarrow.parquet as pq

SRC = os.path.join(os.path.dirname(__file__), "..", "data", "raw", "trips")
DEST = "/taxi/csv/trips"

subprocess.run(["hdfs", "dfs", "-mkdir", "-p", DEST], check=True)

for path in sorted(glob.glob(os.path.join(SRC, "*.parquet"))):
    month = path.split("_")[-1].replace(".parquet", "")          # e.g. 2024-01
    table = pq.read_table(path)
    # "hdfs dfs -put - <path>" reads from standard input, so nothing is saved on the Mac's disk
    put = subprocess.Popen(["hdfs", "dfs", "-put", "-f", "-", f"{DEST}/{month}.csv"],
                           stdin=subprocess.PIPE)
    pacsv.write_csv(table, put.stdin,
                    pacsv.WriteOptions(include_header=False, quoting_style="none"))
    put.stdin.close()
    put.wait()
    print(f"{month}: {table.num_rows:,} rides -> {DEST}/{month}.csv")
