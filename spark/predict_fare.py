"""
PHASE 7: Predict taxi fares with Spark MLlib, running on Hadoop (YARN).

Question:  "How much will a taxi ride cost, before the ride starts?"
Reads:     hdfs:///taxi/clean/trips/          (19.4 million clean rides)
Writes:    hdfs:///taxi/models/fare_rf        (the trained Random Forest model)
           hdfs:///taxi/output/fare_*         (results, CSV)
           results/fare_*.csv                 (same results, for the website)

Run:       ./scripts/spark-submit.sh spark/predict_fare.py

Only facts known BEFORE the ride are used as inputs (distance, zones, hour, weekday, passengers).
Trip duration is NOT used: it is only known after the ride ends, so using it would be cheating.
"""
import csv
import os
import time

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("Phase 7 - Fare prediction (Spark MLlib)").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

TRAIN_SAMPLE = 0.08   # 8% of Jan-May  (about 1.3 million rides; enough to learn, fits in 8 GB RAM)
TEST_SAMPLE = 0.20    # 20% of June   (about 0.6 million rides the model has never seen)
AIRPORTS = {132: 1, 138: 2, 1: 3}   # zone id -> code: 1 = JFK, 2 = LaGuardia, 3 = Newark

def airport_code(col):
    expr = F.lit(0)
    for zone, code in AIRPORTS.items():
        expr = F.when(F.col(col) == zone, code).otherwise(expr)
    return expr

# 1. Load clean rides and pick the inputs ("features") and the answer ("label")
trips = (spark.read.parquet("hdfs:///taxi/clean/trips/")
         .filter(F.col("fare_amount") <= 250)                       # drop a few extreme fares
         .select("month", "trip_distance", "PULocationID", "DOLocationID", "pickup_hour", "weekday_num",
                 F.least(F.coalesce(F.col("passenger_count"), F.lit(1)), F.lit(6)).cast("int").alias("passengers"),
                 F.col("fare_amount").alias("label"))
         .withColumn("pu_airport", airport_code("PULocationID"))
         .withColumn("do_airport", airport_code("DOLocationID")))

# 2. Train on January-May, test on June (the future, from the model's point of view)
train = trips.filter(F.col("month") != "2024-06").sample(fraction=TRAIN_SAMPLE, seed=42).cache()
test = trips.filter(F.col("month") == "2024-06").sample(fraction=TEST_SAMPLE, seed=42).cache()
n_train, n_test = train.count(), test.count()
print(f"\n  Training rides (Jan-May sample): {n_train:,}\n  Test rides (June sample):        {n_test:,}\n")

# 3a. Model 1: Linear Regression (simple straight-line model; zones/hours turned into 0/1 columns)
onehot = OneHotEncoder(inputCols=["PULocationID", "DOLocationID", "pickup_hour", "weekday_num"],
                       outputCols=["pu_vec", "do_vec", "hour_vec", "day_vec"], handleInvalid="keep")
lr_features = VectorAssembler(inputCols=["trip_distance", "pu_vec", "do_vec", "hour_vec", "day_vec",
                                         "passengers"], outputCol="features")
lr_pipeline = Pipeline(stages=[onehot, lr_features, LinearRegression(maxIter=50, regParam=0.01)])

# 3b. Model 2: Random Forest (many decision trees that vote; handles flat airport fares well)
RF_INPUTS = ["trip_distance", "PULocationID", "DOLocationID", "pickup_hour", "weekday_num", "passengers",
             "pu_airport", "do_airport"]
rf_features = VectorAssembler(inputCols=RF_INPUTS, outputCol="features")
rf_pipeline = Pipeline(stages=[rf_features, RandomForestRegressor(
    numTrees=30, maxDepth=10, maxBins=64, subsamplingRate=0.7, seed=42)])

metrics, models, preds = [], {}, {}
for name, pipeline in [("Linear Regression", lr_pipeline), ("Random Forest", rf_pipeline)]:
    start = time.time()
    model = pipeline.fit(train)
    seconds = time.time() - start
    p = model.transform(test).cache()
    row = {"model": name, "train_seconds": round(seconds)}
    for m in ("rmse", "mae", "r2"):
        row[m] = round(RegressionEvaluator(metricName=m).evaluate(p), 3)
    metrics.append(row)
    models[name], preds[name] = model, p
    print(f"  {name:18s} RMSE ${row['rmse']:.2f}   MAE ${row['mae']:.2f}   R2 {row['r2']:.3f}   "
          f"(trained in {seconds:.0f}s)")

rf_model = models["Random Forest"]
rf_pred = preds["Random Forest"]
rf_model.write().overwrite().save("hdfs:///taxi/models/fare_rf")

# 4. Results for the report and website
out = {}
out["fare_model_metrics"] = (["model", "rmse", "mae", "r2", "train_seconds", "train_rows", "test_rows"],
                             [[m["model"], m["rmse"], m["mae"], m["r2"], m["train_seconds"], n_train, n_test]
                              for m in metrics])

importances = rf_model.stages[-1].featureImportances
out["fare_feature_importance"] = (["feature", "importance"],
                                  sorted([[f, round(float(importances[i]), 4)] for i, f in enumerate(RF_INPUTS)],
                                         key=lambda r: -r[1]))

# Predicted vs actual for 2,000 random June rides (for a scatter chart)
lr_sample = preds["Linear Regression"].select("label", F.col("prediction").alias("lr"), "trip_distance",
                                              "PULocationID", "DOLocationID", "pickup_hour", "weekday_num",
                                              "passengers")
sample = (rf_pred.select("label", F.col("prediction").alias("rf"), "trip_distance", "PULocationID",
                         "DOLocationID", "pickup_hour", "weekday_num", "passengers")
          .orderBy(F.rand(7)).limit(2000).collect())
out["fare_predictions_sample"] = (["actual", "predicted", "distance"],
                                  [[r.label, round(r.rf, 2), r.trip_distance] for r in sample])

# Error by trip distance (does the model do worse on long trips?)
bucket = (F.when(F.col("trip_distance") < 1, "0-1").when(F.col("trip_distance") < 2, "1-2")
          .when(F.col("trip_distance") < 5, "2-5").when(F.col("trip_distance") < 10, "5-10")
          .when(F.col("trip_distance") < 20, "10-20").otherwise("20+"))
by_dist = (rf_pred.withColumn("bucket", bucket).groupBy("bucket")
           .agg(F.count("*").alias("rides"), F.round(F.avg("label"), 2).alias("avg_actual"),
                F.round(F.avg("prediction"), 2).alias("avg_predicted"),
                F.round(F.avg(F.abs(F.col("label") - F.col("prediction"))), 2).alias("mae"))
           .collect())
order = ["0-1", "1-2", "2-5", "5-10", "10-20", "20+"]
out["fare_error_by_distance"] = (["miles", "rides", "avg_actual", "avg_predicted", "mae"],
                                 sorted([[r.bucket, r.rides, r.avg_actual, r.avg_predicted, r.mae] for r in by_dist],
                                        key=lambda r: order.index(r[0])))

# Fare calculator: the model's prediction for the 15 most popular routes, every hour and weekday
zones = (spark.read.option("header", True).csv("hdfs:///taxi/raw/zones/taxi_zone_lookup.csv")
         .select(F.col("LocationID").cast("int").alias("id"), "Zone"))
clean = spark.read.parquet("hdfs:///taxi/clean/trips/").filter(F.col("PULocationID") != F.col("DOLocationID"))
routes = (clean.groupBy("PULocationID", "DOLocationID")
          .agg(F.count("*").alias("rides"), F.expr("percentile_approx(trip_distance, 0.5)").alias("distance"),
               F.round(F.avg("fare_amount"), 2).alias("avg_fare"))
          .orderBy(F.desc("rides")).limit(15).cache())
grid = (routes.crossJoin(spark.range(24).select(F.col("id").cast("int").alias("pickup_hour")))
        .crossJoin(spark.range(1, 8).select(F.col("id").cast("int").alias("weekday_num")))
        .withColumn("passengers", F.lit(1))
        .withColumnRenamed("distance", "trip_distance")
        .withColumn("pu_airport", airport_code("PULocationID"))
        .withColumn("do_airport", airport_code("DOLocationID")))
actual_by_hour = (clean.join(routes.select("PULocationID", "DOLocationID"), ["PULocationID", "DOLocationID"])
                  .groupBy("PULocationID", "DOLocationID", "pickup_hour")
                  .agg(F.round(F.avg("fare_amount"), 2).alias("actual_avg_hour")))
calc = (rf_model.transform(grid)
        .join(actual_by_hour, ["PULocationID", "DOLocationID", "pickup_hour"], "left")
        .join(zones.withColumnRenamed("id", "PULocationID").withColumnRenamed("Zone", "from_zone"), "PULocationID")
        .join(zones.withColumnRenamed("id", "DOLocationID").withColumnRenamed("Zone", "to_zone"), "DOLocationID")
        .orderBy(F.desc("rides"), "pickup_hour", "weekday_num")
        .select("from_zone", "to_zone", "trip_distance", "rides", "pickup_hour", "weekday_num",
                F.round("prediction", 2).alias("predicted"), "actual_avg_hour")
        .collect())
out["fare_route_predictions"] = (["from", "to", "miles", "rides", "hour", "weekday_num", "predicted",
                                  "actual_avg_hour"], [list(r) for r in calc])

os.makedirs("results", exist_ok=True)
for name, (header, rows) in out.items():
    spark.createDataFrame(rows, header).coalesce(1).write.mode("overwrite") \
        .option("header", True).csv(f"hdfs:///taxi/output/{name}")
    with open(f"results/{name}.csv", "w", newline="") as f:
        w = csv.writer(f)
        w.writerow(header)
        w.writerows(rows)
    print(f"  Saved results/{name}.csv ({len(rows)} rows)")

print("\n  Model saved in HDFS: hdfs:///taxi/models/fare_rf")
spark.stop()
