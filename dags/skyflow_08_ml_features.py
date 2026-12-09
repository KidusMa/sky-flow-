"""DAG 8 (stretch): delay-prediction feature pipeline + baseline model after each warehouse load.

Features are built by dbt (``ml.ml_delay_features``, point-in-time, leakage-tested) in DAG 6; this
DAG exports them to the lake and retrains the baseline classifier with a time-based split.
"""

from __future__ import annotations

from _common import DEFAULT_ARGS, GOLD_WAREHOUSE, ML_FEATURES, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_08_ml_features",
    schedule=[GOLD_WAREHOUSE],
    start_date=START,
    catchup=False,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["skyflow", "ml"],
    max_active_runs=1,
    doc_md=__doc__,
)
def ml_features():
    @task(outlets=[ML_FEATURES])
    def features_and_model() -> dict:
        from skyflow.pipelines import build_ml_features_and_train

        return build_ml_features_and_train()

    features_and_model()


ml_features()
