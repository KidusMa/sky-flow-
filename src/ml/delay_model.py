"""Export point-in-time delay features and train a baseline delay classifier.

Features come from the dbt model ``ml.ml_delay_features`` (leakage-guarded in SQL and by a dbt
test). Training uses a strict time-based split: the most recent ``test_days`` are held out, and
the model never sees a flight that departed after any test flight.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import duckdb
import numpy as np
import pandas as pd
from skyflow.utils.config import load_settings, resolve_path
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake, build_lake

log = get_logger(__name__)

LABEL = "label_is_delayed"
NUMERIC = [
    "hour_of_day",
    "day_of_week",
    "month",
    "distance_km",
    "dep_airport_hour_departures",
    "arr_airport_hour_departures",
    "hist_dep_airport_delay_rate",
    "hist_arr_airport_delay_rate",
    "hist_airline_delay_rate",
    "hist_route_avg_delay_minutes",
    "hist_route_avg_duration_minutes",
    "hist_route_flights",
    "dep_temperature_c",
    "dep_wind_speed_kt",
    "dep_wind_gust_kt",
    "dep_visibility_m",
    "dep_precip_mm",
    "arr_wind_speed_kt",
    "arr_visibility_m",
]
BOOLEAN = ["is_weekend", "is_domestic", "dep_thunderstorm", "dep_snow", "arr_thunderstorm"]
CATEGORICAL = ["aircraft_type", "dep_flight_category", "arr_flight_category"]
FEATURES = NUMERIC + BOOLEAN + CATEGORICAL


@dataclass
class TrainResult:
    model_path: str
    metrics: dict[str, Any]


def load_features(duckdb_path: str | None = None) -> pd.DataFrame:
    settings = load_settings()
    path = str(resolve_path(duckdb_path or settings["warehouse"]["duckdb_path"]))
    con = duckdb.connect(path, read_only=True)
    try:
        return con.execute("select * from ml.ml_delay_features order by departure_ts").df()
    finally:
        con.close()


def export_features(lake: Lake | None = None, duckdb_path: str | None = None) -> str:
    """Write the feature table to gold/ml_delay_features (Parquet) for notebooks/feature stores."""
    lake = lake or build_lake()
    df = load_features(duckdb_path)
    return lake.write(df, "gold", "ml_delay_features", mode="overwrite", basename="ml_delay_features.parquet")


def time_split(df: pd.DataFrame, test_days: int = 2) -> tuple[pd.DataFrame, pd.DataFrame]:
    days = pd.to_datetime(df["departure_ts"], utc=True).dt.floor("D")
    cutoff = days.max() - pd.Timedelta(days=test_days - 1)
    return df[days < cutoff], df[days >= cutoff]


def _matrix(df: pd.DataFrame) -> pd.DataFrame:
    x = df[FEATURES].copy()
    for c in BOOLEAN:
        x[c] = x[c].astype("float64")
    for c in NUMERIC:
        x[c] = pd.to_numeric(x[c], errors="coerce").astype("float64")
    for c in CATEGORICAL:
        x[c] = x[c].astype("string").fillna("UNKNOWN").astype("category")
    return x


def build_pipeline():
    from sklearn.compose import ColumnTransformer
    from sklearn.ensemble import HistGradientBoostingClassifier
    from sklearn.pipeline import Pipeline
    from sklearn.preprocessing import OrdinalEncoder

    pre = ColumnTransformer(
        [
            (
                "cat",
                OrdinalEncoder(
                    handle_unknown="use_encoded_value", unknown_value=-1, encoded_missing_value=-1
                ),
                CATEGORICAL,
            )
        ],
        remainder="passthrough",
        verbose_feature_names_out=False,
    )
    n_cat = len(CATEGORICAL)
    clf = HistGradientBoostingClassifier(
        max_iter=300,
        learning_rate=0.05,
        max_leaf_nodes=31,
        l2_regularization=1.0,
        categorical_features=list(range(n_cat)),
        random_state=42,
    )
    return Pipeline([("pre", pre), ("model", clf)])


def train(
    df: pd.DataFrame | None = None, test_days: int = 2, lake: Lake | None = None, min_rows: int = 200
) -> TrainResult:
    import joblib
    from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

    df = load_features() if df is None else df
    if len(df) < min_rows:
        raise ValueError(f"only {len(df)} labelled flights; need at least {min_rows} to train")
    train_df, test_df = time_split(df, test_days)
    if train_df.empty or test_df.empty or train_df[LABEL].nunique() < 2:
        raise ValueError("time split produced an empty or single-class training/test set")
    pipe = build_pipeline()
    pipe.fit(_matrix(train_df), train_df[LABEL].astype(int))
    proba = pipe.predict_proba(_matrix(test_df))[:, 1]
    y = test_df[LABEL].astype(int).to_numpy()
    base_rate = float(train_df[LABEL].mean())
    metrics = {
        "trained_at": datetime.now(UTC).isoformat(),
        "train_rows": len(train_df),
        "test_rows": len(test_df),
        "train_period": [str(train_df["departure_ts"].min()), str(train_df["departure_ts"].max())],
        "test_period": [str(test_df["departure_ts"].min()), str(test_df["departure_ts"].max())],
        "test_delay_rate": float(y.mean()),
        "roc_auc": float(roc_auc_score(y, proba)) if len(np.unique(y)) > 1 else None,
        "pr_auc": float(average_precision_score(y, proba)) if y.any() else None,
        "brier": float(brier_score_loss(y, proba)),
        "brier_baseline": float(brier_score_loss(y, np.full_like(proba, base_rate))),
        "features": FEATURES,
    }
    lake = lake or build_lake()
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
    # the joblib artefact sits next to the lake on local disk; on S3/MinIO it is also uploaded
    model_dir = (
        Path(lake.root) / "gold" / "models" if lake.backend == "local" else Path("/tmp/skyflow-models")
    )
    model_dir.mkdir(parents=True, exist_ok=True)
    model_path = model_dir / f"delay_model_{stamp}.joblib"
    joblib.dump(pipe, model_path)
    if lake.backend != "local":
        with lake.filesystem.open_output_stream(
            f"{lake.dataset_dir('gold', 'models')}/{model_path.name}"
        ) as out:
            out.write(model_path.read_bytes())
    lake.write_json(metrics, "gold", f"models/delay_model_{stamp}.metrics.json")
    lake.write(
        pd.DataFrame(
            [{k: v for k, v in metrics.items() if k != "features"} | {"model": model_path.name}]
        ).astype({"train_period": str, "test_period": str}),
        "quality",
        "model_metrics",
        partition_ts=datetime.now(UTC),
    )
    log.info(
        "delay model %s: %s",
        model_path.name,
        json.dumps({k: metrics[k] for k in ("roc_auc", "pr_auc", "brier")}),
    )
    return TrainResult(str(model_path), metrics)
