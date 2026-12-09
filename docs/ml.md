# ML: flight-delay prediction features

DAG `skyflow_08_ml_features` runs after every warehouse load (Asset `gold/warehouse`). It builds a
point-in-time feature table with dbt, exports it to the lake and trains a baseline model.

```bash
skyflow ml --test-days 2          # same thing from the command line
```

## Feature table `ml.ml_delay_features`

One row per flight with a known delay (`dbt/models/ml/ml_delay_features.sql`).

| Group | Columns |
|---|---|
| Calendar | `hour_of_day`, `day_of_week`, `month`, `is_weekend` |
| Flight | `distance_km`, `is_domestic`, `aircraft_type` |
| Congestion | `dep_airport_hour_departures`, `arr_airport_hour_departures` |
| History (lagged) | `hist_dep_airport_delay_rate`, `hist_arr_airport_delay_rate`, `hist_airline_delay_rate`, `hist_route_avg_delay_minutes`, `hist_route_avg_duration_minutes`, `hist_route_flights` |
| Weather at departure | `dep_temperature_c`, `dep_wind_speed_kt`, `dep_wind_gust_kt`, `dep_visibility_m`, `dep_precip_mm`, `dep_thunderstorm`, `dep_snow`, `dep_flight_category` |
| Weather at arrival | `arr_wind_speed_kt`, `arr_visibility_m`, `arr_thunderstorm`, `arr_flight_category` |
| Labels | `label_delay_minutes`, `label_is_delayed` (> 15 min) |

**No look-ahead.** History features use a window that ends 24 hours *before* departure
(`range between interval 30 days preceding and interval 24 hours preceding`): a delay is only
known after the flight lands, so the most recent day is excluded. Both limits are dbt vars
(`ml_history_days`, `ml_label_lag_hours`). The singular test
`assert_ml_features_have_no_lookahead` recounts `hist_route_flights` with a self-join and fails
if any row used a later flight.

## Baseline model

`src/ml/delay_model.py`: scikit-learn `HistGradientBoostingClassifier` with native categorical
handling, trained on a **time-based split** (the last `--test-days` days are the test set; a
random split would leak the future into training).

Outputs:

- `data/gold/models/delay_model_<timestamp>.joblib` (also uploaded to the lake on S3/MinIO)
- `gold/models/delay_model_<timestamp>.metrics.json`: ROC AUC, PR AUC, Brier score and the
  base-rate Brier baseline
- `quality/model_metrics/`: one row per training run, for tracking over time

On the synthetic demo data the baseline reaches ROC AUC ≈ 0.66 and a Brier score of 0.122 against
0.134 for always predicting the base rate. These numbers only show the pipeline works. With live
OpenSky data, expect different results, because delay is a proxy measure (see
[How delay is measured](architecture.md#how-delay-is-measured)).
