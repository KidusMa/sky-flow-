"""DAG 5: bronze -> silver (clean, normalise, dedupe, quarantine) after validation passes."""

from __future__ import annotations

from _common import BRONZE_VALIDATED, DEFAULT_ARGS, SILVER, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_05_silver",
    schedule=[BRONZE_VALIDATED],
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skyflow", "silver"],
    max_active_runs=1,
    doc_md=__doc__,
)
def silver():
    @task(outlets=[SILVER])
    def build() -> dict:
        from skyflow.pipelines import build_silver

        # rebuild today and yesterday so late-arriving data (e.g. OpenSky's nightly flights) lands
        report = build_silver(days_back=1)
        return {"validation": report["validation"]}

    build()


silver()
