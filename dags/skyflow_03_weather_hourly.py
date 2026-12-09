"""DAG 3: NOAA Aviation Weather Center METARs for the busiest airports (hourly)."""

from __future__ import annotations

from _common import BRONZE_WEATHER, DEFAULT_ARGS, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_03_weather_hourly",
    schedule="@hourly",
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skyflow", "ingestion", "bronze", "noaa"],
    max_active_runs=1,
    doc_md=__doc__,
)
def weather_hourly():
    @task(outlets=[BRONZE_WEATHER])
    def metars() -> dict:
        from skyflow.ingestion.noaa_weather import ingest_weather

        return ingest_weather().as_dict()

    metars()


weather_hourly()
