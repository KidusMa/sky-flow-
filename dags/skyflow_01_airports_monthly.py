"""DAG 1: download airports, countries, airlines, routes and aircraft types (monthly)."""

from __future__ import annotations

from _common import BRONZE_REFERENCE, DEFAULT_ARGS, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_01_airports_monthly",
    schedule="@monthly",
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skyflow", "ingestion", "bronze"],
    max_active_runs=1,
    doc_md=__doc__,
)
def airports_monthly():
    @task
    def ourairports() -> list[dict]:
        from skyflow.ingestion.ourairports import ingest_ourairports

        return [r.as_dict() for r in ingest_ourairports()]

    @task
    def openflights() -> list[dict]:
        from skyflow.ingestion.openflights import ingest_openflights

        return [r.as_dict() for r in ingest_openflights()]

    @task
    def aircraft_registry() -> dict:
        """Optional enrichment (icao24 -> aircraft model). Failure here never blocks the reference data."""
        from skyflow.ingestion.opensky import ingest_aircraft_registry
        from skyflow.utils.logging import get_logger

        try:
            return ingest_aircraft_registry().as_dict()
        except Exception as exc:  # noqa: BLE001
            get_logger(__name__).warning("aircraft registry skipped: %s", exc)
            return {"skipped": str(exc)}

    @task(outlets=[BRONZE_REFERENCE])
    def publish(*results) -> int:
        return sum(len(r) if isinstance(r, list) else 1 for r in results)

    publish(ourairports(), openflights(), aircraft_registry())


airports_monthly()
