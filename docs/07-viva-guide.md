# Viva Guide: demo steps and likely questions

## The project in 30 seconds (say this first)
> "I analysed **20 million New York taxi rides** using **Hadoop**. I stored the data in **HDFS**,
> counted rides per hour with **MapReduce**, cleaned the data and ran SQL analysis with **Spark on
> YARN**, and presented the results on a **dashboard website**. The main findings are that demand
> peaks on weekday evenings, 90% of rides start in Manhattan, and riders paid $538 million in six
> months."

## The one picture to remember: the library
| Hadoop part | Library analogy |
|---|---|
| **HDFS** | The shelves: big data cut into boxes (128 MB blocks) |
| NameNode | The catalogue: knows which box holds what |
| DataNode | The shelves themselves |
| **YARN** | The manager: hands out work and space |
| **MapReduce** | Helpers each count one box (map), then one person adds up the counts (reduce) |
| **Spark** | Faster helpers who keep their notes in their head (memory) instead of writing them down |

---

## Live demo (about 5 minutes)
Open **Terminal** first.

**1. Show Hadoop is running**
```bash
cd ~/Documents/BDA-Project
source scripts/env.sh
jps
```
Say: *"These are Hadoop's 5 services: NameNode and DataNode are the storage, ResourceManager and
NodeManager are the compute."* (If nothing shows: `./scripts/start-hadoop.sh`.)

**2. Show the data in HDFS**
```bash
hdfs dfs -ls -h /taxi/raw/trips
```
Then open **http://localhost:9870** → Utilities → Browse the file system → `/taxi`.
Say: *"The 2 GB text version is split into 18 blocks of 128 MB."*

**3. Run MapReduce live** (takes about 80 seconds)
```bash
./scripts/run_rides_per_hour.sh
```
While it runs, open **http://localhost:8088** and show the job running.
Say: *"18 map tasks run in parallel, one per block, then the reducer adds up the totals."*

**4. Show the code** (`mapreduce/rides_per_hour/mapper.py`, about 10 lines)
Say: *"The mapper takes the hour from the pickup time and outputs hour-tab-1."*

**5. Open the website** (`website/index.html`): Home → Dashboard → Report.

---

## Likely questions, with simple answers

**What is big data?**
Data too large, fast or messy for one normal program to handle. It's usually described by the 5 Vs:
Volume, Velocity, Variety, Veracity, Value.

**What is Hadoop?**
An open-source framework that stores and processes big data by splitting it across many machines.
Its core parts are HDFS (storage), YARN (resource management) and MapReduce (processing).

**What is HDFS and why blocks?**
Hadoop's file system. Big files are cut into 128 MB blocks so different machines can store and
process different parts **at the same time**.

**What is replication? Why is yours 1?**
HDFS keeps copies of each block (normally 3) so data survives a machine failure. I have only one
machine, so there's nowhere to put extra copies.

**What is pseudo-distributed mode?**
All Hadoop services run on one computer, but as separate processes talking over the network, exactly
like a real cluster. The same code runs on a real cluster unchanged.

**Explain MapReduce with your example.**
Map: each ride → `(hour, 1)`. Shuffle: Hadoop groups the same hours together. Reduce: add them up →
`(18, 1456754)`. The 18 blocks were mapped in parallel.

**What is a combiner?**
A mini-reducer that runs on each mapper's output before it's sent on. Mine cut 20.3 million
records to 432, which saves a lot of network traffic.

**What is Hadoop Streaming?**
It lets you write the mapper and reducer in any language (I used Python). They read from standard
input and write to standard output.

**What is YARN?**
Yet Another Resource Negotiator. It decides which job gets how much memory and CPU, and where tasks
run. ResourceManager = master, NodeManager = worker.

**Why did you also use Spark?**
MapReduce writes to disk between every step, so multi-step work is slow. Spark keeps data in memory
and supports SQL. It still uses HDFS for storage and YARN for resources.

**Why Spark SQL and not Hive?**
Both run SQL over data in HDFS. Spark SQL is faster and needs no extra metastore service on a laptop.
The queries would work in Hive almost unchanged.

**What is Parquet? Why convert to CSV?**
Parquet is a compressed **columnar** format: 20M rows in 326 MB, and queries read only the columns
they need. Hadoop Streaming reads plain text lines, so I made a CSV copy (2 GB) for MapReduce. Spark
reads Parquet directly.

**How did you clean the data?**
Six rules in Spark: fare > 0, total > 0, distance between 0 and 100 miles, duration between 1 minute
and 5 hours, known zones, pickup date inside the file's month. They removed 915,028 rows (4.5%).

**What is partitioning?**
The clean data is stored in one folder per month, so a query about May only reads May's folder.

**What happens if a node fails?**
The data survives because of replication. Tasks are re-run on another node. I actually saw this:
some Spark executors ran out of memory, and Spark re-ran their tasks automatically, so the job still
finished correctly.

**What problems did you face?**
Disk over 90% full made YARN mark the node unhealthy (jobs stuck at ACCEPTED). Java 25 was too new,
so I used Java 17. Spark executors ran out of memory, so I gave them one task each. (Details are in
the final report, section 7.)

**What are your main findings?**
6–7 pm is the busiest hour and 4 am the quietest (12× difference). Thursday is the busiest day and
Monday the quietest. 90% of rides start in Manhattan, with JFK and LaGuardia in the top 10 zones. The
average fare is $18.98, and card tips are about 25%.

**Why are cash tips zero?**
The meter only records card tips. So tip analysis uses card payments only.

**How would this scale?**
Add machines: HDFS spreads more blocks and YARN runs more tasks in parallel. The code stays the
same; only the configuration changes.

**What would you add next?**
More years of data, machine learning (fare prediction with Spark MLlib), live streaming with Kafka,
and a map view of pickups.

---

## Fare prediction questions

**What did you predict, and how?**
The fare of a ride before it starts. I trained a Random Forest with Spark MLlib on YARN, using distance,
pickup and drop-off zones, hour, weekday and passengers. It's off by $2.73 on average (R² = 0.91).

**Why didn't you use trip duration?**
Duration is only known after the ride ends. Using it would be data leakage: the model would look accurate
in testing but could never be used for a real prediction.

**Why train on January–May and test on June?**
That's how the model would be used in real life: learn from the past, predict the future. A random split
would mix days from the same weeks and make the score look better than it really is.

**What do MAE, RMSE and R² mean?**
MAE is the average error in dollars ($2.73). RMSE punishes big errors more ($4.74). R² is how much of the
variation in fares the model explains (0.91 = 91%).

**Why Random Forest over Linear Regression?**
It was more accurate ($2.73 vs $3.00) because it learns rules that aren't straight lines, such as the
$70 flat fare between JFK and Manhattan.

**What matters most to the model?**
Trip distance (63%), then airport pickup and drop-off (31% together). Hour and weekday barely matter,
because the meter charges mainly by distance.

**Why only 8% of the data for training?**
To fit in my laptop's 8 GB of RAM. On a real cluster, the same code would train on all 19 million rides.

---

## Key numbers to remember
| | |
|---|---|
| Raw rides | **20,332,093** |
| Clean rides | **19,417,065** (4.5% removed) |
| Data size | 326 MB Parquet / **2 GB** CSV / **18 blocks** |
| Busiest hour | **6–7 pm** (1.46M rides) |
| Busiest day | **Thursday** |
| Top zone | **Midtown Center** |
| Total paid | **$538 million** |
| Average fare | **$18.98** |
| MapReduce run time | about **78 seconds**, 18 map tasks |
| Fare prediction error | **$2.73** average (Random Forest, R² 0.914) |
