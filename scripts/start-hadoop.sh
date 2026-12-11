#!/bin/bash
# Starts the 5 Hadoop services on this Mac (no SSH needed).
source "$(dirname "$0")/env.sh"

# First run only: format the NameNode (creates an empty HDFS)
if [ ! -d "$HOME/bda-hadoop/data/namenode/current" ]; then
  echo ">> Formatting HDFS for the first time..."
  hdfs namenode -format -nonInteractive
fi

echo ">> Starting HDFS (storage)...";      hdfs --daemon start namenode
                                            hdfs --daemon start datanode
                                            hdfs --daemon start secondarynamenode
echo ">> Starting YARN (compute)...";      yarn --daemon start resourcemanager
                                            yarn --daemon start nodemanager
sleep 5
echo ">> Running Java processes:"; jps | grep -v Jps
echo
echo "HDFS web UI: http://localhost:9870    YARN web UI: http://localhost:8088"
