# Phase 4: Data cleaning with Spark (on Hadoop)

**Goal:** remove rides that can't be right, so every later answer is based on trustworthy data.

## Why Spark?
MapReduce writes to disk after every step, which makes it slow for multi-step work like cleaning.
**Apache Spark** keeps data in memory between steps and is much faster. It still runs **on Hadoop**:
- it reads from and writes to **HDFS**
- it gets its workers ("executors") from **YARN**, and shows up at http://localhost:8088 like any other job

```bash
./scripts/spark-submit.sh spark/clean_trips.py
```
`scripts/spark-submit.sh` runs Spark with `--master yarn`, meaning "run on the Hadoop cluster".

## Cleaning rules
Applied one after another. A row is counted under the **first** rule it fails.

| Rule (a good ride must…) | Rows removed |
|---|---|
| Have a pickup date inside its file's month | 149 |
| Have a fare above $0 | 324,077 |
| Have a total amount above $0 | 0 (already caught by the fare rule) |
| Have a distance above 0 and at most 100 miles | 338,720 |
| Last between 1 minute and 5 hours | 69,747 |
| Start and end in a known zone (1–263; 264/265 mean "unknown") | 182,335 |
| **Total removed** | **915,028 (4.5%)** |

**20,332,093 raw rides → 19,417,065 clean rides**

## New columns added
| Column | Meaning |
|---|---|
| `pickup_hour` | 0–23 |
| `pickup_date`, `weekday` | e.g. 2024-01-01, Mon |
| `duration_min` | Ride length in minutes |
| `tip_pct` | Tip as % of the fare (**card only**, because cash tips aren't recorded) |
| `pickup_zone`, `pickup_borough`, `dropoff_zone`, `dropoff_borough` | Place names, joined from the zone lookup file |

## Output
`hdfs:///taxi/clean/trips/`: Parquet, **partitioned by month** (one folder per month, e.g. `month=2024-01`).
Partitioning means a query about one month only reads that month's folder.

## Problem hit and fix
Some Spark executors ran out of memory (`SparkOutOfMemoryError`): each had 1 GB but was running 2 tasks at once.
Spark/YARN **automatically re-ran the lost tasks** on a new executor and the job still finished correctly.
This is Hadoop's **fault tolerance**. Fix for later jobs: one task per executor (`--executor-cores 1`).
