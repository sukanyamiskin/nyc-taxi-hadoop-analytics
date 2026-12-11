#!/bin/bash
# Runs the "rides per hour" MapReduce job on Hadoop, written in JAVA.
# (Same job as run_rides_per_hour.sh, which uses Python.)
# Usage (from the project folder):   ./scripts/run_rides_per_hour_java.sh
# Watch it live at http://localhost:8088
set -e
cd "$(dirname "$0")/.."
source scripts/env.sh

JOB=mapreduce/rides_per_hour_java
INPUT=/taxi/csv/trips
OUTPUT=/taxi/output/rides_per_hour_java

# 1. Compile the Java code against Hadoop's libraries and pack it into a .jar file
rm -rf $JOB/build && mkdir -p $JOB/build
javac -classpath "$(hadoop classpath)" -d $JOB/build $JOB/*.java
jar -cf $JOB/rides-per-hour.jar -C $JOB/build .
echo "Built: $JOB/rides-per-hour.jar"

# 2. Hadoop refuses to overwrite an existing output folder, so remove the old one
hdfs dfs -rm -r -f $OUTPUT

# 3. Send the job to Hadoop (YARN)
hadoop jar $JOB/rides-per-hour.jar RidesPerHour $INPUT $OUTPUT

# 4. Copy the answer out of HDFS into the project's results folder
mkdir -p results
hdfs dfs -cat $OUTPUT/part-* | sort > results/rides_per_hour_java.tsv
echo "Saved: results/rides_per_hour_java.tsv"
