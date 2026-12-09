"""DAG 6: dbt gold star schema (DuckDB) -> tests -> gold Parquet + PostgreSQL warehouse (daily)."""

from __future__ import annotations

from _common import DEFAULT_ARGS, GOLD_WAREHOUSE, START
from airflow.sdk import dag, task


@dag(
    dag_id="skyflow_06_dbt_gold",
    schedule="@daily",
    start_date=START,
    catchup=False,
    default_args={**DEFAULT_ARGS, "retries": 1},
    tags=["skyflow", "gold", "dbt"],
    max_active_runs=1,
    doc_md=__doc__,
)
def dbt_gold():
    @task
    def dbt_build() -> dict:
        from skyflow.pipelines import build_gold

        return build_gold()  # dbt build = run models + run tests; any failing test fails the task

    @task
    def export_parquet() -> int:
        from skyflow.pipelines import export_gold

        return len(export_gold())

    @task(outlets=[GOLD_WAREHOUSE])
    def load_postgres() -> dict:
        from skyflow.pipelines import load_warehouse

        return load_warehouse()

    built = dbt_build()
    built >> [export_parquet(), load_postgres()]


dbt_gold()
