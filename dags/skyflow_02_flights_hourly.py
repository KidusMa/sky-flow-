"""DAG 2: OpenSky state vectors + completed flights (hourly).

Rate limits: one active run at a time and the ``opensky`` pool (1 slot) serialise all calls. A 429
that asks us to wait longer than ``max_retry_after_seconds`` raises, and Airflow retries later
with exponential backoff instead of holding a worker.
"""

from __future__ import annotations

from datetime import timedelta

from _common import BRONZE_FLIGHTS, DEFAULT_ARGS, START
from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="skyflow_02_flights_hourly",
    schedule="@hourly",
    start_date=START,
    catchup=False,
    default_args={**DEFAULT_ARGS, "retry_delay": timedelta(minutes=15)},
    tags=["skyflow", "ingestion", "bronze", "opensky"],
    max_active_runs=1,
    doc_md=__doc__,
)
def flights_hourly():
    @task(pool="opensky")
    def state_vectors() -> dict:
        from skyflow.ingestion.opensky import ingest_states

        return ingest_states().as_dict()

    @task(pool="opensky", outlets=[BRONZE_FLIGHTS])
    def completed_flights() -> dict:
        from skyflow.ingestion.opensky import ingest_flights

        end = get_current_context().get("data_interval_end")
        return ingest_flights(end=end).as_dict()

    state_vectors() >> completed_flights()


flights_hourly()
