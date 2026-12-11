# Phase 7: Fare Prediction with Spark MLlib

## Goal
Predict how much a taxi ride will cost **before it starts**, using a machine-learning model trained on
the cleaned trip data in HDFS. This removes one of the project's earlier limitations ("it does not
predict taxi fares").

## Inputs and output
| | Columns |
|---|---|
| **Inputs (features)** | trip distance, pickup zone, drop-off zone, hour of day, day of week, passengers, airport pickup/drop-off flag |
| **Output (label)** | fare amount in dollars (meter fare, before tips, tolls and taxes) |

**Trip duration is not used.** It is only known after the ride ends, so using it would let the model
"cheat" (this is called *data leakage*).

## Method
1. Read the 19.4 million clean rides from `hdfs:///taxi/clean/trips/`.
2. **Train/test split by time:** train on January–May, test on June. The model is judged on rides
   it has never seen, from a later month, just like real use.
3. Sample 8% of January–May (**1,283,357 rides**) for training and 20% of June (**677,337 rides**)
   for testing, so the job fits in an 8 GB laptop.
4. Train two models with **Spark MLlib**, running on YARN:
   - **Linear Regression:** fare = a straight-line combination of the inputs (zones, hours and days
     are turned into 0/1 columns with one-hot encoding).
   - **Random Forest:** 30 decision trees (depth 10) that each predict a fare and then average.
     It can learn non-linear rules such as the **$70 flat fare** between JFK and Manhattan.
5. Measure accuracy on June with **MAE** (average error in dollars), **RMSE** (penalises big
   errors more) and **R²** (share of fare variation explained; 1.0 = perfect).
6. Save the trained model to `hdfs:///taxi/models/fare_rf` and the results to
   `hdfs:///taxi/output/fare_*` and `results/fare_*.csv`.

Run it with:
```bash
./scripts/spark-submit.sh spark/predict_fare.py
```

## Results
| Model | MAE (typical error) | RMSE | R² | Training time |
|---|---|---|---|---|
| Linear Regression | $3.00 | $5.03 | 0.904 | 10 s |
| **Random Forest** | **$2.73** | **$4.74** | **0.914** | 55 s |

- The **Random Forest is the better model**: its predictions are off by **$2.73** on average, and
  it explains **91%** of the variation in fares.
- **73%** of test rides were predicted within **$3** of the real fare.
- **What matters most** (feature importance): trip distance 63%, airport pickup 21%, airport
  drop-off 10%, pickup zone 4%, drop-off zone 2%. Hour, weekday and passengers matter very little.
- **Error grows with distance:** about $2 for trips under 2 miles, $3–4 for 2–20 miles, and $8 for
  trips over 20 miles (long trips often have tolls, traffic or negotiated fares).

| Trip length | Rides tested | Avg actual | Avg predicted | Avg error |
|---|---|---|---|---|
| 0–1 mi | 142,381 | $7.98 | $8.59 | $2.15 |
| 1–2 mi | 223,996 | $12.11 | $11.72 | $2.11 |
| 2–5 mi | 194,953 | $19.75 | $19.02 | $3.01 |
| 5–10 mi | 62,697 | $34.92 | $33.89 | $4.17 |
| 10–20 mi | 47,909 | $61.36 | $60.30 | $3.78 |
| 20+ mi | 5,401 | $79.47 | $74.88 | $8.00 |

## Why the error isn't zero
The model doesn't know about traffic jams, waiting time, route detours or negotiated fares. These
change the meter fare but aren't known before the ride.

## Limitations and next steps
- Trained on a sample (8%) to fit in 8 GB RAM; a real cluster could use all 19 million rides.
- Could add weather, holidays or live traffic as extra inputs.
- Could try Gradient-Boosted Trees, or tune the Random Forest (more trees, deeper trees).
