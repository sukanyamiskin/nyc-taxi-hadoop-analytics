# Final Report: NYC Taxi Trip Analytics with Hadoop

## 1. Abstract
This project uses the Hadoop ecosystem to store, clean and analyse **20.3 million** New York City
yellow-taxi rides from January to June 2024 (2 GB as text). The data was loaded into **HDFS**,
processed in parallel with **MapReduce** and **Apache Spark** running on **YARN**, and the results
were published on a dashboard website. Key findings: demand peaks on **weekday evenings
(Thursday 6–7 pm)**, **90% of rides start in Manhattan**, the airports are among the top pickup
zones, and riders paid **$538 million** in six months, with card users tipping **25%** on average.

## 2. Introduction
### Problem
Data is created faster than traditional tools can handle. One program on one computer struggles to
process tens of millions of records, especially messy, real-world ones. Big data frameworks solve
this by **splitting the data and the work across many machines**.

### Objective
To use Big Data and Analytics frameworks and tools to handle, process and analyse a huge dataset,
end to end: ingestion → storage → cleaning → processing → analysis → visualisation.

### Questions answered
1. When do people take taxis (hour, weekday)?
2. Where do rides start, and which journeys are most common?
3. How do fares, distances and tips change through the day?
4. How do people pay?
5. How messy is the raw data, and how much needs cleaning?

## 3. Dataset
| Item | Detail |
|---|---|
| Source | NYC Taxi & Limousine Commission (TLC) Trip Record Data (public) |
| Scope | Yellow taxis, January–June 2024 |
| Rows | 20,332,093 rides (19,417,065 after cleaning) |
| Columns | 19 (times, distance, zones, fare, tip, total, payment type, …) |
| Size | 326 MB as Parquet; 2.0 GB as CSV text |
| Extra | Taxi zone lookup (265 zones → borough and name) |

**The 5 Vs here:** Volume (20M rows), Velocity (a new file every month), Variety (Parquet, CSV,
lookup table), Veracity (negative fares, zero distances, missing values), Value (demand and
pricing insights).

## 4. Tools and architecture
| Layer | Tool | Role |
|---|---|---|
| Storage | **HDFS** (Hadoop 3.5) | Stores files as 128 MB blocks |
| Resource management | **YARN** | Gives memory/CPU to jobs |
| Batch processing | **MapReduce** (Hadoop Streaming, Python) | Rides-per-hour count |
| Cleaning and SQL | **Apache Spark 4.3** (PySpark, Spark SQL) on YARN | Cleaning rules, 9 analyses |
| Formats | Parquet (columnar), CSV (text) | Storage and MapReduce input |
| Presentation | HTML/JavaScript dashboard | Charts, insights, report |

**Setup:** Hadoop in *pseudo-distributed mode*. All services (NameNode, DataNode,
SecondaryNameNode, ResourceManager, NodeManager) run on one MacBook (8 GB RAM) but behave exactly
like a cluster. Replication is 1 because there's only one machine.

```
NYC TLC website ──► HDFS /taxi/raw (Parquet) ──► HDFS /taxi/csv (CSV, 18 blocks) ──► MapReduce ──┐
                          │                                                                        │
                          └──► Spark: clean ──► HDFS /taxi/clean (Parquet, by month) ──► Spark SQL ─┤
                                                                                                    ▼
                                                         results/*.csv ──► Dashboard website
```

## 5. Methodology
### Phase 1: Setup
Installed Hadoop 3.5.0 and Java 17 with Homebrew. Configured `core-site.xml` (HDFS address),
`hdfs-site.xml` (replication 1, 128 MB blocks), `mapred-site.xml` (run on YARN, 1 GB per task) and
`yarn-site.xml` (4 GB for jobs). Services are started without SSH using `hdfs/yarn --daemon start`.

### Phase 2: Ingestion
Downloaded six monthly Parquet files and loaded them into HDFS with `hdfs dfs -put`. Checked them
with `hdfs fsck` (status HEALTHY).

### Phase 3: MapReduce
Converted Parquet to CSV directly into HDFS (2 GB → 18 blocks). A Python **mapper** emits
`hour → 1` for each ride; a **combiner** pre-sums inside each block; the **reducer** adds the
totals. 19 map tasks ran in parallel; the combiner cut 20.3 million intermediate records to just
**432** before the shuffle. Run time: about **78 seconds**.

### Phase 4: Cleaning (Spark)
Six rules removed **915,028 rows (4.5%)**: zero/negative fares (324,077), zero or over-100-mile
distances (338,720), unknown zones (182,335), durations under 1 minute or over 5 hours (69,747) and
dates outside the file's month (149). Added columns (hour, weekday, duration, tip %, zone names)
and wrote the result to HDFS as Parquet partitioned by month (503 MB). Run time: about 158 seconds.

### Phase 5: Analysis (Spark SQL)
Nine SQL queries on the clean table (top zones, boroughs, weekdays, weekday × hour, fares by hour,
payment types, monthly summary, top routes, headline figures). Results were written to HDFS and
copied to `results/`. Run time: about 44 seconds.

### Phase 6: Presentation
`scripts/build_website.py` collects every result into the dashboard website (`website/index.html`).

## 6. Results
### When
- Busiest hour: **6–7 pm** (1,456,754 rides); quietest: **4–5 am** (120,837), **12×** fewer
- **26%** of all rides happen between 4 and 8 pm
- Busiest weekday: **Thursday** (120,127 rides/day); quietest: **Monday** (89,238)
- Busiest single slot of the week: **Thursday 6–7 pm** (about 9,226 rides in that hour)
- Saturday night is busy: midnight on Sunday averages 6,062 rides vs 1,589 on Wednesday
- Weekday 8 am is commuter time: Monday 8 am averages 4,300 rides vs 1,868 on Sunday

### Where
- Top pickup zones: Midtown Center (925,793), Upper East Side South (922,610), Upper East Side North
  (856,848), **JFK Airport** (821,418), Midtown East (680,979)
- **90%** of rides start in Manhattan; Queens (1.66M) is mostly the two airports
- Most common journey: Upper East Side South → Upper East Side North (137,874 rides, $8.87 avg fare)

### Money
- Total paid by riders: **$538.1 million** in 6 months
- Average fare **$18.98**, distance **3.31 miles**, ride time **16.3 minutes**
- Highest average fare at **5 am** ($26.36, 5.98 miles): longer, often airport trips
- Card tips average **25.2%**, highest in the evening (about 27% at 7 pm)
- Payment: card **76%**, cash **13%**, flex fare 9%

## 7. Challenges and solutions
| Challenge | Solution |
|---|---|
| Hadoop needs Java 8/11/17, but the Mac had Java 25 | Installed Java 17 alongside it, used only by Hadoop |
| Jobs stuck at ACCEPTED, 0% | Disk was 92% full; YARN marks a node unhealthy above 90%. Freed space and raised the threshold |
| Hadoop's start scripts need SSH to localhost | Started each service directly with `--daemon start` |
| MapReduce streaming reads text, but the data was Parquet | Converted to CSV, streaming straight into HDFS |
| Spark executors ran out of memory (1 GB, 2 tasks each) | Spark re-ran the lost tasks automatically (fault tolerance); then set 1 task per executor |
| Dirty data | Six explicit cleaning rules, each counted and reported |

## 8. Conclusion
The project shows the full big data workflow on a real 20-million-row dataset. HDFS stored the data
as blocks; MapReduce and Spark processed those blocks in parallel on YARN; Spark SQL made analysis as
simple as writing SQL. The same code would run unchanged on a multi-machine cluster with far more
data. The only changes needed would be configuration (more nodes, replication 3).

## 9. Future scope
- Run on a real multi-node cluster (or a cloud service such as Amazon EMR) with several years of data
- Add **Hive** tables for permanent SQL access, or **HBase** for fast lookups
- Predict fares or demand with **Spark MLlib**
- Stream live data with **Kafka + Spark Structured Streaming**
- Map pickup density by zone on a geographic map

## 10. References
1. NYC Taxi & Limousine Commission, *TLC Trip Record Data*, nyc.gov/site/tlc/about/tlc-trip-record-data.page
2. Apache Hadoop 3.5 documentation, hadoop.apache.org
3. Apache Spark 4 documentation, spark.apache.org
4. Dean, J. & Ghemawat, S. (2004), *MapReduce: Simplified Data Processing on Large Clusters*, OSDI
5. Apache Parquet documentation, parquet.apache.org
