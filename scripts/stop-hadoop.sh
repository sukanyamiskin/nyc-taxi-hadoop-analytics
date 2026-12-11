#!/bin/bash
# Stops all Hadoop services. Your HDFS data stays on disk.
source "$(dirname "$0")/env.sh"
yarn --daemon stop nodemanager
yarn --daemon stop resourcemanager
hdfs --daemon stop secondarynamenode
hdfs --daemon stop datanode
hdfs --daemon stop namenode
echo ">> Hadoop stopped."; jps | grep -v Jps || true
