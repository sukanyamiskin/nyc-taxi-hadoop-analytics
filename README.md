# NYC Taxi Trip Analytics with Hadoop

Big Data Analytics project: 20.3 million NYC yellow-taxi rides (Jan–Jun 2024) stored in **HDFS**,
processed with **MapReduce** and **Spark on YARN**, and presented on a dashboard website.

**Start here:** open `website/index.html` in a browser (double-click it in Finder).

## Folder guide
| Folder | What's inside |
|---|---|
| `website/` | The dashboard website (`index.html`) and its data (`data.js`) |
| `docs/` | Report notes for each phase, the **final report** (06) and the **viva guide** (07) |
| `results/` | Every answer, as CSV/TSV files (open in Excel or Numbers) |
| `mapreduce/` | The MapReduce job: Python version (`rides_per_hour/`) and Java version (`rides_per_hour_java/`) |
| `spark/` | Spark jobs: cleaning (Phase 4) and SQL analysis (Phase 5) |
| `scripts/` | Start/stop Hadoop, run jobs, rebuild the website |
| `hadoop-conf/` | Copies of the Hadoop configuration files |
| `data/raw/` | The downloaded taxi files |

## Get the data
The raw taxi files (326 MB) are not stored in this repository. Download them from the
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page) page:
```bash
mkdir -p data/raw/trips
for m in 01 02 03 04 05 06; do
  curl -L -o data/raw/trips/yellow_tripdata_2024-$m.parquet \
    https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_2024-$m.parquet
done
```
The zone names file is already included in `data/raw/zones/`.

## Run everything again
```bash
cd ~/Documents/BDA-Project
./scripts/start-hadoop.sh                         # 1. start Hadoop
source scripts/env.sh                             # 2. load Hadoop commands
./scripts/run_rides_per_hour.sh                   # 3. MapReduce: rides per hour
./scripts/spark-submit.sh spark/clean_trips.py    # 4. Spark: clean the data
./scripts/spark-submit.sh spark/analyze_trips.py  # 5. Spark SQL: analysis
./scripts/spark-submit.sh spark/predict_fare.py   # 6. Spark MLlib: fare prediction
.venv/bin/python scripts/build_website.py         # 7. refresh the website
./scripts/stop-hadoop.sh                          # stop Hadoop when done
```
Hadoop's own dashboards: http://localhost:9870 (HDFS storage) · http://localhost:8088 (YARN jobs)
