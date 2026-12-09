# Data lineage: OpenLineage + Marquez

```bash
# .env
OPENLINEAGE_URL=http://marquez:5000
OPENLINEAGE_DISABLED=false        # Airflow's own OpenLineage provider (task-level events)

docker compose --profile lineage up -d
```

Marquez UI: <http://localhost:3002>, API: <http://localhost:5000>. Everything is a no-op while
`OPENLINEAGE_URL` is empty, and a lineage backend that is down never fails a pipeline task.

## What is emitted

| Producer | Jobs | Datasets |
|---|---|---|
| `skyflow.utils.lineage.lineage_run` | `ingest.ourairports`, `ingest.openflights`, `ingest.opensky_states`, `ingest.opensky_flights`, `ingest.noaa_metar`, `validate.bronze`, `transform.silver`, `warehouse.load_postgres` | source APIs (`https://host` + path), lake datasets (`file` or `s3://bucket` + path), DuckDB tables, Postgres tables (`postgres://host:5432`, `warehouse.gold.<table>`) |
| `dbt-ol` (openlineage-dbt) | one job per dbt model and test: `dbt-run-skyflow.skyflow.gold.skyflow.<model>.build.run` | DuckDB relations, including column-level lineage |
| Airflow provider | one job per task, `<dag_id>.<task_id>` | |

SkyFlow's own events carry a **ParentRunFacet** pointing at the Airflow task
(`AIRFLOW_CTX_DAG_ID` / `TASK_ID` / `DAG_RUN_ID`), so Marquez nests them under the task that ran
them. `skyflow.warehouse.dbt_runner` switches from `dbt` to `dbt-ol` automatically when
`OPENLINEAGE_URL` is set.

Verified against Marquez 0.51.1: a silver build and a dbt build produced 46 jobs in namespace
`skyflow`, and the lineage graph of `silver/flights` links the bronze datasets through
`transform.silver`.

**Limitation:** dbt reads silver with `read_parquet()` / `delta_scan()`, so in Marquez the dbt
staging models appear with DuckDB inputs rather than the silver file datasets. The two halves of
the graph meet at the DuckDB gold tables (`warehouse.load_postgres` reads them).
