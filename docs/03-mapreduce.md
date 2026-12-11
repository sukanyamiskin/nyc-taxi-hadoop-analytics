# Phase 3: MapReduce (counting 20 million rides by hour)

**Question:** Which hour of the day has the most taxi rides?

## Step 1: Convert Parquet to CSV
Hadoop Streaming reads plain text lines, so `scripts/parquet_to_csv.py` converted the 6 Parquet
files to CSV and streamed them directly into HDFS at `/taxi/csv/trips/`.
- Size went from 329 MB (Parquet) to **2 GB** (CSV), which shows how well Parquet compresses
- HDFS split the 2 GB into **18 blocks** of up to 128 MB

## Step 2: The idea of MapReduce
| Stage | Who does it | What happens | Example |
|---|---|---|---|
| **Map** | `mapper.py`, many copies in parallel (one per block) | Each ride becomes `hour → 1` | `18:42 pickup` becomes `18  1` |
| **Combine** | `reducer.py`, run early on each mapper | Adds up the 1s *inside each block* before sending | 80,000 × `18 1` becomes one `18 80000` |
| **Shuffle and sort** | Hadoop, automatically | Groups all values for the same hour together | all the `18` lines go to the same reducer |
| **Reduce** | `reducer.py` | Adds up the totals for each hour | `18  1456754` |

## Step 3: Test locally first
The Linux/Mac pipe `cat | mapper | sort | reducer` behaves exactly like MapReduce on a small sample:
```bash
head -5 sample.csv | python3 mapper.py | sort | python3 reducer.py
```

## Step 4: Run on Hadoop
```bash
./scripts/run_rides_per_hour.sh
```
This uses **Hadoop Streaming**, which lets the mapper and reducer be written in Python instead of Java.

## Job statistics (from Hadoop's output)
| Metric | Value | Meaning |
|---|---|---|
| Map tasks launched | 19 | One task per input split (roughly one per block), running in parallel |
| Map input records | 20,332,093 | Every ride was read |
| Map output records | 20,332,093 | One `hour 1` pair per ride |
| Combine output records | **432** | The combiner shrank 20 million pairs to 432 before the shuffle |
| Reduce input records | 432 | So the reducer only had to receive 432 lines |
| Total time | about 1 min 23 s | On a single 8 GB Mac |

**Key insight:** the combiner cut network traffic by about 47,000 times. On a real cluster, moving
data between machines is the slowest part, so combiners matter a lot.

## Result (`results/rides_per_hour.tsv`)
- **Busiest hour: 18:00 (6–7 pm) with 1,456,754 rides**, the evening rush hour
- **Quietest hour: 04:00 with 120,837 rides**, 12 times fewer than the peak
- Rides climb steadily from 6 am, peak in the evening, and stay high until about 11 pm (nightlife)
- Total across all hours = 20,332,093, which matches the input exactly (no rides lost)
