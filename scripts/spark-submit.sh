#!/bin/bash
# Runs a Spark job ON HADOOP (YARN), reading and writing HDFS.
# Usage (from the project folder):   ./scripts/spark-submit.sh spark/clean_trips.py
# Watch it live at http://localhost:8088 (and Spark's own page via the "ApplicationMaster" link).
set -e
cd "$(dirname "$0")/.."
source scripts/env.sh
export SPARK_HOME="$PWD/.venv/lib/python3.11/site-packages/pyspark"
export PYSPARK_PYTHON="$PWD/.venv/bin/python"
export PATH="$SPARK_HOME/bin:$PATH"

# First run only: upload Spark's libraries to HDFS once, so every job doesn't re-upload ~400 MB
if ! hdfs dfs -test -e /spark/spark-jars.zip 2>/dev/null; then
  echo ">> Uploading Spark libraries to HDFS (first time only)..."
  (cd "$SPARK_HOME/jars" && zip -q -r -0 /tmp/spark-jars.zip .)
  hdfs dfs -mkdir -p /spark
  hdfs dfs -put -f /tmp/spark-jars.zip /spark/spark-jars.zip
  rm /tmp/spark-jars.zip
fi

# --master yarn : run on the Hadoop cluster (not just inside this Terminal)
# 2 executors x 1 GB, 1 task each: small enough for an 8 GB Mac (2 tasks per 1 GB ran out of memory)
spark-submit \
  --master yarn \
  --deploy-mode client \
  --driver-memory 1g \
  --executor-memory 1g \
  --executor-cores 1 \
  --num-executors 2 \
  --conf spark.yarn.archive=hdfs:///spark/spark-jars.zip \
  --conf spark.sql.shuffle.partitions=16 \
  --conf spark.ui.showConsoleProgress=true \
  "$@"
