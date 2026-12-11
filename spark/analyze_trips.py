"""
PHASE 5: Answer business questions with Spark SQL, running on Hadoop (YARN).

Reads:   hdfs:///taxi/clean/trips/          (clean rides from Phase 4)
Writes:  hdfs:///taxi/output/<question>/    (each answer, as CSV, in HDFS)
         results/<question>.csv             (a copy in the project folder for the website)

Run:     ./scripts/spark-submit.sh spark/analyze_trips.py
"""
import os

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("Phase 5 - Taxi analysis (Spark SQL)").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

# Register the clean data as a SQL table called "trips"
spark.read.parquet("hdfs:///taxi/clean/trips/").createOrReplaceTempView("trips")

QUESTIONS = {
    # 1. Where do most rides start?
    "top_pickup_zones": """
        SELECT pickup_zone AS zone, pickup_borough AS borough, COUNT(*) AS rides
        FROM trips
        GROUP BY pickup_zone, pickup_borough
        ORDER BY rides DESC
        LIMIT 10""",

    # 2. Which boroughs do rides start in?
    "rides_by_borough": """
        SELECT pickup_borough AS borough, COUNT(*) AS rides
        FROM trips
        GROUP BY pickup_borough
        ORDER BY rides DESC""",

    # 3. Which day of the week is busiest? (average per day, because months have different numbers of Mondays etc.)
    "rides_by_weekday": """
        SELECT weekday, weekday_num,
               COUNT(*) AS rides,
               COUNT(DISTINCT pickup_date) AS days,
               ROUND(COUNT(*) / COUNT(DISTINCT pickup_date)) AS avg_rides_per_day
        FROM trips
        GROUP BY weekday, weekday_num
        ORDER BY weekday_num""",

    # 4. Weekday x hour: when exactly is the city busiest? (average rides in that hour, per day)
    "weekday_hour": """
        SELECT weekday, weekday_num, pickup_hour AS hour,
               ROUND(COUNT(*) / COUNT(DISTINCT pickup_date)) AS avg_rides
        FROM trips
        GROUP BY weekday, weekday_num, pickup_hour
        ORDER BY weekday_num, hour""",

    # 5. How do fares, distance and tips change through the day?
    "fares_by_hour": """
        SELECT pickup_hour AS hour,
               ROUND(AVG(fare_amount), 2)   AS avg_fare,
               ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
               ROUND(AVG(tip_pct), 1)       AS avg_tip_pct_card
        FROM trips
        GROUP BY pickup_hour
        ORDER BY hour""",

    # 6. How do people pay, and how much do they tip?
    "payment_types": """
        SELECT CASE payment_type WHEN 1 THEN 'Credit card' WHEN 2 THEN 'Cash'
                                 WHEN 3 THEN 'No charge'   WHEN 4 THEN 'Dispute'
                                 WHEN 0 THEN 'Flex fare'   ELSE 'Other' END AS payment,
               COUNT(*) AS rides,
               ROUND(AVG(tip_amount), 2) AS avg_tip
        FROM trips
        GROUP BY 1
        ORDER BY rides DESC""",

    # 7. Month by month: rides and money
    "monthly_summary": """
        SELECT month,
               COUNT(*) AS rides,
               ROUND(SUM(total_amount)) AS revenue,
               ROUND(AVG(fare_amount), 2) AS avg_fare,
               ROUND(AVG(trip_distance), 2) AS avg_distance_miles
        FROM trips
        GROUP BY month
        ORDER BY month""",

    # 8. The most common journeys (pickup zone -> drop-off zone)
    "top_routes": """
        SELECT pickup_zone, dropoff_zone, COUNT(*) AS rides,
               ROUND(AVG(fare_amount), 2) AS avg_fare
        FROM trips
        WHERE PULocationID <> DOLocationID
        GROUP BY pickup_zone, dropoff_zone
        ORDER BY rides DESC
        LIMIT 10""",

    # 9. Headline numbers
    "summary": """
        SELECT COUNT(*) AS rides,
               ROUND(SUM(total_amount)) AS revenue,
               ROUND(AVG(fare_amount), 2) AS avg_fare,
               ROUND(AVG(trip_distance), 2) AS avg_distance_miles,
               ROUND(AVG(duration_min), 1) AS avg_duration_min,
               ROUND(AVG(tip_pct), 1) AS avg_tip_pct_card,
               ROUND(AVG(passenger_count), 2) AS avg_passengers
        FROM trips""",
}

os.makedirs("results", exist_ok=True)
for name, sql in QUESTIONS.items():
    answer = spark.sql(sql)
    answer.coalesce(1).write.mode("overwrite").option("header", True).csv(f"hdfs:///taxi/output/{name}")
    answer.toPandas().to_csv(f"results/{name}.csv", index=False)
    print(f"\n=== {name} ===")
    answer.show(10, truncate=False)

spark.stop()
