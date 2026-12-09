"""DAG 7: refresh Metabase (sync schema, rescan values, upsert cards and dashboards) after each
warehouse load, i.e. daily."""

from __future__ import annotations

from _common import DEFAULT_ARGS, GOLD_WAREHOUSE, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_07_dashboards",
    schedule=[GOLD_WAREHOUSE],
    start_date=START,
    catchup=False,
    default_args=DEFAULT_ARGS,
    tags=["skyflow", "bi", "metabase"],
    max_active_runs=1,
    doc_md=__doc__,
)
def dashboards():
    @task
    def refresh() -> dict:
        from skyflow.pipelines import refresh_dashboards

        return refresh_dashboards()

    refresh()


dashboards()
