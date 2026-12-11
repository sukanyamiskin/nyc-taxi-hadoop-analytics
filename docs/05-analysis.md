# Phase 5: Analysis with Spark SQL (on Hadoop)

**Goal:** answer business questions about the 19.4 million clean rides using SQL.

## How
`spark/analyze_trips.py` registers the clean data in HDFS as a SQL table called `trips`, then runs
9 SQL queries on YARN. Each answer is saved twice:
- in HDFS: `hdfs:///taxi/output/<question>/` (CSV)
- in the project: `results/<question>.csv` (used by the website)

```bash
./scripts/spark-submit.sh spark/analyze_trips.py
```

Example query (top pickup zones):
```sql
SELECT pickup_zone AS zone, pickup_borough AS borough, COUNT(*) AS rides
FROM trips
GROUP BY pickup_zone, pickup_borough
ORDER BY rides DESC
LIMIT 10
```
Spark turns this SQL into parallel tasks across the data blocks, the same split-process-combine
idea as MapReduce, but planned automatically and run in memory.

## Headline numbers (clean data, Jan–Jun 2024)
| Measure | Value |
|---|---|
| Clean rides | 19,417,065 |
| Total paid by riders (fares + taxes + tips) | $538.1 million |
| Average fare | $18.98 |
| Average distance | 3.31 miles |
| Average ride time | 16.3 minutes |
| Average card tip | 25.2% of the fare |
| Average passengers | 1.33 |

## Findings
**Where**
- Top pickup zones: Midtown Center (925,793), Upper East Side South (922,610), Upper East Side North (856,848), **JFK Airport** (821,418)
- 8 of the top 10 zones are in Manhattan; the other 2 are the airports (JFK, LaGuardia)
- By borough: Manhattan 17.5M rides (90%), Queens 1.66M (mostly airports), Brooklyn 233K
- Most common journey: Upper East Side South → Upper East Side North (137,874 rides, avg fare $8.87), so short hops within the same neighbourhood dominate

**When**
- Busiest weekday: **Thursday** (120,127 rides per day on average); quietest: **Monday** (89,238)
- Busiest single slot of the week: **Thursday 6–7 pm**
- Weekday mornings (7–9 am) are busy with commuters; weekend late nights (Saturday night into Sunday) are much busier than weekday late nights

**Money**
- Fares are highest at **5 am** (avg $26.36, 5.98 miles): early-morning trips are longer, often to airports
- Card tips are highest in the evening (about 27% around 7 pm) and lower in the morning (about 22–23%)
- 76% of rides are paid by card (14.8M) and 13% in cash (2.6M). Cash tips aren't recorded, so tip analysis uses card payments only
- May was the biggest month (3.57M rides, $102.1M paid)

## Why Spark SQL instead of Hive?
Both run SQL on data stored in HDFS. Spark SQL was chosen because it's faster (in-memory) and needs no
extra metastore service on a single laptop. The queries would run almost unchanged in Hive.
