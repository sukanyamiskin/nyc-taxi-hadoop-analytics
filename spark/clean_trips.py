"""
PHASE 4: Clean the taxi data with Spark, running on Hadoop (YARN).

Reads:   hdfs:///taxi/raw/trips/*.parquet     (20.3 million raw rides)
Writes:  hdfs:///taxi/clean/trips/            (clean rides, Parquet, one folder per month)
         results/cleaning_report.csv          (how many rows each rule removed)

Run:     ./scripts/spark-submit.sh spark/clean_trips.py
"""
import csv
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Phase 4 - Clean taxi trips").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

raw = spark.read.parquet("hdfs:///taxi/raw/trips/")
zones = (spark.read.option("header", True).csv("hdfs:///taxi/raw/zones/taxi_zone_lookup.csv")
         .select(F.col("LocationID").cast("int").alias("id"), "Borough", "Zone"))

# Add the columns the rules need
df = (raw
      .withColumn("duration_min",
                  (F.unix_timestamp("tpep_dropoff_datetime") - F.unix_timestamp("tpep_pickup_datetime")) / 60)
      # the month the file belongs to, taken from its name: ..._2024-01.parquet -> "2024-01"
      .withColumn("file_month", F.regexp_extract(F.input_file_name(), r"(\d{4}-\d{2})\.parquet", 1)))
df = df.cache()     # keep in memory/disk: the rules below read it several times

# Each cleaning rule, in plain words, with the condition a GOOD row must meet
RULES = [
    ("Pickup date outside the file's month", F.date_format("tpep_pickup_datetime", "yyyy-MM") == F.col("file_month")),
    ("Fare zero or negative",                F.col("fare_amount") > 0),
    ("Total amount zero or negative",        F.col("total_amount") > 0),
    ("Distance zero or over 100 miles",      (F.col("trip_distance") > 0) & (F.col("trip_distance") <= 100)),
    ("Duration under 1 min or over 5 hours", (F.col("duration_min") >= 1) & (F.col("duration_min") <= 300)),
    ("Unknown pickup or drop-off zone",      F.col("PULocationID").between(1, 263) & F.col("DOLocationID").between(1, 263)),
]

total = df.count()
report, remaining = [], df
for name, good in RULES:
    before = remaining.count()
    remaining = remaining.filter(good)
    after = remaining.count()
    report.append((name, before - after))
    print(f"  {name:40s} removed {before - after:>10,}")

# Add handy columns for analysis, and attach zone names
clean = (remaining
         .withColumn("pickup_hour", F.hour("tpep_pickup_datetime"))
         .withColumn("pickup_date", F.to_date("tpep_pickup_datetime"))
         .withColumn("weekday", F.date_format("tpep_pickup_datetime", "EEE"))      # Mon, Tue, ...
         .withColumn("weekday_num", F.dayofweek("tpep_pickup_datetime"))          # 1 = Sunday
         .withColumn("month", F.col("file_month"))
         .withColumn("tip_pct", F.when(F.col("payment_type") == 1,
                                       F.round(100 * F.col("tip_amount") / F.col("fare_amount"), 2)))
         .join(zones.withColumnRenamed("id", "PULocationID")
                    .withColumnRenamed("Borough", "pickup_borough").withColumnRenamed("Zone", "pickup_zone"),
               "PULocationID", "left")
         .join(zones.withColumnRenamed("id", "DOLocationID")
                    .withColumnRenamed("Borough", "dropoff_borough").withColumnRenamed("Zone", "dropoff_zone"),
               "DOLocationID", "left")
         .drop("file_month", "store_and_fwd_flag"))

clean.write.mode("overwrite").partitionBy("month").parquet("hdfs:///taxi/clean/trips/")
kept = spark.read.parquet("hdfs:///taxi/clean/trips/").count()

print(f"\n  Raw rides:   {total:,}\n  Clean rides: {kept:,}\n  Removed:     {total - kept:,} "
      f"({100 * (total - kept) / total:.1f}%)")

os.makedirs("results", exist_ok=True)
with open("results/cleaning_report.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["step", "rows"])
    w.writerow(["Raw rides", total])
    for name, n in report:
        w.writerow([name, n])
    w.writerow(["Clean rides", kept])
print("  Saved results/cleaning_report.csv")
spark.stop()
