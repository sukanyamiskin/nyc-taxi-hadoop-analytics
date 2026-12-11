# Phase 1: Hadoop setup (pseudo-distributed mode on macOS)

## What was installed
| Tool | Version | Why |
|---|---|---|
| Hadoop | 3.5.0 (Homebrew) | HDFS + YARN + MapReduce |
| Java (OpenJDK) | 17 | Hadoop runs on the JVM |
| Python | 3.11 | MapReduce scripts (Hadoop Streaming) and Spark later |

## Folder layout
```
~/bda-hadoop/conf     Hadoop config files (HADOOP_CONF_DIR)
~/bda-hadoop/data     HDFS storage (namenode metadata, datanode blocks)
~/bda-hadoop/logs     Service logs: check here when something fails
project/scripts       env.sh, start-hadoop.sh, stop-hadoop.sh
project/hadoop-conf   Copy of the 4 config files (for the report)
```

## The 5 Hadoop services (check with `jps`)
| Service | Layer | Job |
|---|---|---|
| NameNode | HDFS | Master: knows which file is made of which blocks, and where they are |
| DataNode | HDFS | Worker: stores the actual 128 MB blocks |
| SecondaryNameNode | HDFS | Periodically checkpoints NameNode metadata |
| ResourceManager | YARN | Master: schedules jobs and hands out memory/CPU |
| NodeManager | YARN | Worker: runs the containers (map/reduce tasks) |

## Key config choices
- `fs.defaultFS = hdfs://localhost:9000`: the address of HDFS.
- `dfs.replication = 1`: only one machine, so one copy (real clusters use 3).
- `dfs.blocksize = 128 MB`: files are split into 128 MB blocks.
- `mapreduce.framework.name = yarn`: MapReduce jobs run on YARN.
- YARN gets 4 GB of the Mac's 8 GB RAM; each map/reduce task gets 1 GB.
- Disk-health threshold raised to 98% (the Mac's disk was 92% full; the default limit of 90% made the NodeManager UNHEALTHY and jobs got stuck in ACCEPTED).
- Services start with `hdfs/yarn --daemon start`, so no SSH is needed (real clusters use `start-dfs.sh`, which SSHes to every worker).

## Daily commands
```bash
./scripts/start-hadoop.sh        # start the cluster
source scripts/env.sh            # load Hadoop commands into your terminal
jps                              # list running Hadoop services
hdfs dfs -ls /                   # browse HDFS
./scripts/stop-hadoop.sh         # stop (data is kept)
```
Web UIs: HDFS at http://localhost:9870 · YARN at http://localhost:8088

## Verification
Ran the built-in `wordcount` MapReduce example on YARN against a file in HDFS:
the output `big 3, data 3, hadoop 2, ...` was correct.

## Problems hit and fixes
| Symptom | Cause | Fix |
|---|---|---|
| Job stuck at ACCEPTED, 0% | NodeManager UNHEALTHY: disk above 90% | Raised `max-disk-utilization-per-disk-percentage` to 98 |
| `Unable to load native-hadoop library` warning | No native libs for macOS ARM | Harmless; Hadoop uses its Java versions |
