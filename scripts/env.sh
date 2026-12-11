# Load Hadoop settings into your terminal:   source scripts/env.sh
export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
export HADOOP_HOME=/opt/homebrew/opt/hadoop/libexec
export HADOOP_CONF_DIR="$HOME/bda-hadoop/conf"
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$PATH"

# Short demo commands (work from any folder after: source scripts/env.sh)
BDA="$HOME/Documents/BDA-Project"
alias show-mapper="cat $BDA/mapreduce/rides_per_hour/mapper.py"                  # show the mapper code
alias show-reducer="cat $BDA/mapreduce/rides_per_hour/reducer.py"                # show the reducer code
alias run-mr="$BDA/scripts/run_rides_per_hour.sh"                                # run MapReduce on Hadoop
alias mr-output="hdfs dfs -cat /taxi/output/rides_per_hour/part-00000"           # show MapReduce result from HDFS
alias show-sql="cat $BDA/spark/analyze_trips.py"                                 # show the SQL queries
alias run-sql="(cd $BDA && ./scripts/spark-submit.sh spark/analyze_trips.py)"    # run Spark SQL analysis on YARN
alias sql-output="hdfs dfs -cat '/taxi/output/top_pickup_zones/part-*'"            # show one SQL answer from HDFS
alias run-fare="(cd $BDA && ./scripts/spark-submit.sh spark/predict_fare.py)"    # run fare prediction on YARN
# Java version of the same MapReduce job
alias show-mapper-java="cat $BDA/mapreduce/rides_per_hour_java/RidesMapper.java"     # show the Java mapper
alias show-reducer-java="cat $BDA/mapreduce/rides_per_hour_java/RidesReducer.java"   # show the Java reducer
alias run-mr-java="$BDA/scripts/run_rides_per_hour_java.sh"                          # compile + run Java MapReduce on Hadoop
alias mr-output-java="hdfs dfs -cat /taxi/output/rides_per_hour_java/part-r-00000"   # show Java MapReduce result from HDFS
