"""Delay model: time-based split, training on a frame with a known signal, guard rails."""

from __future__ import annotations

import numpy as np
import pandas as pd
import pytest

pytest.importorskip("sklearn")
from skyflow.ml import delay_model as dm  # noqa: E402


def feature_frame(n: int = 1200, days: int = 6, seed: int = 7) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    start = pd.Timestamp("2026-11-27", tz="UTC")
    df = pd.DataFrame(
        {
            "departure_ts": start + pd.to_timedelta(rng.integers(0, days * 86400, n), unit="s"),
            **{c: rng.normal(size=n) for c in dm.NUMERIC},
            **{c: rng.random(n) < 0.2 for c in dm.BOOLEAN},
            "aircraft_type": rng.choice(["A320", "B738", None], n),
            "dep_flight_category": rng.choice(["VFR", "IFR", "LIFR"], n),
            "arr_flight_category": rng.choice(["VFR", "IFR"], n),
        }
    )
    # delays are driven by thunderstorms and the airport's historical delay rate
    logit = -1.8 + 2.5 * df["dep_thunderstorm"] + 1.2 * df["hist_dep_airport_delay_rate"]
    df[dm.LABEL] = rng.random(n) < 1 / (1 + np.exp(-logit))
    return df.sort_values("departure_ts").reset_index(drop=True)


def test_time_split_never_puts_future_rows_in_training():
    df = feature_frame()
    train, test = dm.time_split(df, test_days=2)
    assert len(train) + len(test) == len(df)
    assert train["departure_ts"].max() < test["departure_ts"].min()
    assert test["departure_ts"].dt.floor("D").nunique() == 2


def test_train_learns_signal_and_writes_artifacts(lake):
    result = dm.train(feature_frame(), test_days=2, lake=lake)
    m = result.metrics
    assert m["roc_auc"] > 0.7  # the synthetic signal is strong
    assert m["brier"] < m["brier_baseline"]
    assert result.model_path.startswith(lake.root)
    import joblib

    model = joblib.load(result.model_path)
    proba = model.predict_proba(dm._matrix(feature_frame(50, seed=1)))[:, 1]
    assert ((proba >= 0) & (proba <= 1)).all()
    assert not lake.read("quality", "model_metrics").empty


def test_train_refuses_tiny_or_single_class_data(lake):
    with pytest.raises(ValueError, match="need at least"):
        dm.train(feature_frame(50), lake=lake)
    df = feature_frame()
    df[dm.LABEL] = False
    with pytest.raises(ValueError, match="single-class"):
        dm.train(df, lake=lake)
