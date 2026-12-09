"""Shared settings for SkyFlow DAGs (Airflow 3.x, TaskFlow API + data-aware Asset scheduling)."""

from __future__ import annotations

from datetime import timedelta

import pendulum
from airflow.sdk import Asset

START = pendulum.datetime(2026, 1, 1, tz="UTC")

DEFAULT_ARGS = {
    "owner": "skyflow",
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(hours=1),
}

# Assets describe data products; downstream DAGs are triggered when upstream tasks update them.
BRONZE_REFERENCE = Asset("skyflow://bronze/reference")
BRONZE_FLIGHTS = Asset("skyflow://bronze/flights")
BRONZE_WEATHER = Asset("skyflow://bronze/weather")
BRONZE_VALIDATED = Asset("skyflow://bronze/validated")
SILVER = Asset("skyflow://silver")
GOLD_WAREHOUSE = Asset("skyflow://gold/warehouse")
ML_FEATURES = Asset("skyflow://gold/ml_delay_features")
