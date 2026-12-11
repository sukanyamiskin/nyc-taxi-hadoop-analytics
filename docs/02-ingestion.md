# Phase 2: Data ingestion (getting the data into Hadoop)

**Ingestion** means bringing raw data from outside into the big data system.

## The dataset
- **Source:** NYC Taxi & Limousine Commission (TLC) trip records, which are public
- **What:** every yellow taxi ride in New York, January to June 2024
- **Size:** 20,332,093 rides, 19 columns, 329 MB (Parquet format)
- **Extra file:** `taxi_zone_lookup.csv`, which maps zone numbers to place names (e.g. 132 = JFK Airport)

| Month | Rides |
|---|---|
| Jan 2024 | 2,964,624 |
| Feb 2024 | 3,007,526 |
| Mar 2024 | 3,582,628 |
| Apr 2024 | 3,514,289 |
| May 2024 | 3,723,833 |
| Jun 2024 | 3,539,193 |

## Steps
1. Downloaded the files from the TLC website into `data/raw/`.
2. Created folders in HDFS and copied the files in:
   ```bash
   hdfs dfs -mkdir -p /taxi/raw/trips /taxi/raw/zones
   hdfs dfs -put data/raw/trips/*.parquet /taxi/raw/trips/
   hdfs dfs -put data/raw/zones/taxi_zone_lookup.csv /taxi/raw/zones/
   ```
3. Checked the files' health with `hdfs fsck /taxi -files -blocks`: **HEALTHY**, 7 files in 7 blocks.
4. Explored the data with `scripts/explore_data.py`, which reads the files directly from HDFS.

## What is Parquet?
A **columnar** file format: it stores each column together instead of storing row by row.
- It compresses very well (20 million rows in only 329 MB).
- It's fast to analyse, because a query reads only the columns it needs.
- It's the standard format in Hadoop, Spark and Hive.

## Why is each file only 1 block?
HDFS splits files into **128 MB blocks**. Each of our files is about 50 MB, so each fits in one block.
A 1 GB file would be split into 8 blocks, and on a real cluster those blocks would be spread across
different machines so they can be processed in parallel.

## Data quality problems found (January alone)
| Problem | Count |
|---|---|
| Negative fares | 37,448 |
| Zero-distance trips | 60,371 |
| Missing passenger count | 140,162 |
| Pickup date outside January | 18 |

These are cleaned in Phase 4. This is the **Veracity** "V" of big data: real data is messy.

## Useful HDFS commands
```bash
hdfs dfs -ls -h /taxi/raw/trips     # list files
hdfs dfs -du -h /taxi               # space used
hdfs dfs -cat /taxi/raw/zones/taxi_zone_lookup.csv | head   # peek at a text file
hdfs fsck /taxi -files -blocks      # health and block details
```
