"""DAG 4: Great Expectations on new bronze data. Runs whenever any ingestion DAG publishes.

Critical expectation failures fail the run, so DAG 5 (silver) is not triggered for bad data.
"""

from __future__ import annotations

from _common import BRONZE_FLIGHTS, BRONZE_REFERENCE, BRONZE_VALIDATED, BRONZE_WEATHER, DEFAULT_ARGS, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_04_validation",
    schedule=(BRONZE_REFERENCE | BRONZE_FLIGHTS | BRONZE_WEATHER),
    start_date=START,
    catchup=False,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["skyflow", "quality"],
    max_active_runs=1,
    doc_md=__doc__,
)
def validation():
    @task
    def reference() -> list[dict]:
        from skyflow.pipelines import REFERENCE_DATASETS, validate_bronze

        return validate_bronze(datasets=REFERENCE_DATASETS)

    @task
    def events() -> list[dict]:
        from skyflow.pipelines import EVENT_DATASETS, validate_bronze

        return validate_bronze(datasets=EVENT_DATASETS)

    @task(outlets=[BRONZE_VALIDATED])
    def passed(ref: list[dict], ev: list[dict]) -> int:
        return len(ref) + len(ev)

    passed(reference(), events())


validation()
