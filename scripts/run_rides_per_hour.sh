#!/bin/bash
# Runs the "rides per hour" MapReduce job on Hadoop.
# Usage (from the project folder):   ./scripts/run_rides_per_hour.sh
# Watch it live at http://localhost:8088
set -e
cd "$(dirname "$0")/.."
source scripts/env.sh

JOB=mapreduce/rides_per_hour
INPUT=/taxi/csv/trips
OUTPUT=/taxi/output/rides_per_hour

# Hadoop refuses to overwrite an existing output folder, so remove the old one
hdfs dfs -rm -r -f $OUTPUT

# Hadoop Streaming lets us write the mapper and reducer in Python.
#   -files     ships our scripts to every worker
#   -combiner  runs the reducer early on each mapper's output, so far less data is shuffled
hadoop jar $HADOOP_HOME/share/hadoop/tools/lib/hadoop-streaming-*.jar \
  -D mapreduce.job.name="Rides per hour" \
  -files $JOB/mapper.py,$JOB/reducer.py \
  -mapper  "python3 mapper.py" \
  -combiner "python3 reducer.py" \
  -reducer "python3 reducer.py" \
  -input  $INPUT \
  -output $OUTPUT

# Copy the answer out of HDFS into the project's results folder
mkdir -p results
hdfs dfs -cat $OUTPUT/part-* | sort > results/rides_per_hour.tsv
echo "Saved: results/rides_per_hour.tsv"
