# SkyFlow ✈️ Global Aviation Data Platform

SkyFlow ingests free global aviation data (OpenSky, OurAirports, OpenFlights, NOAA), lands it in a
bronze → silver → gold lakehouse with Great Expectations quality gates, models a star schema with
dbt on DuckDB, publishes it to a PostgreSQL warehouse and serves Metabase dashboards — all
orchestrated by Airflow 3 and runnable with one `docker compose up`.

```
OpenSky API ─┐
OurAirports ─┤          ┌─ Bronze (raw Parquet, year/month/day) ─┐
OpenFlights ─┼─ Airflow ┤   Great Expectations (bronze gate)      ├─ dbt (DuckDB) ─ Gold star schema
NOAA METAR  ─┘          └─ Silver (clean, typed, deduped) ────────┘        │
                                                                   PostgreSQL warehouse ─ Metabase
```

## Questions it answers

| Question | Where |
|---|---|
| Which airports have the most traffic? | `gold.mart_airport_traffic`, Airport Analytics dashboard |
| Which countries have the most flights? | `gold.mart_country_traffic`, Geographic dashboard |
| Which airlines operate the most routes? | `gold.mart_airline_summary`, Airline dashboard |
| Which airports experience the highest delays? | `gold.mart_airport_traffic` (+ `fact_delay`) |
| Which aircraft models fly the most? | `gold.mart_aircraft_usage`, Aircraft dashboard |
| What are the busiest hours of the day? | `gold.mart_hourly_traffic`, Busiest Hours dashboard |
| How does weather affect flight operations? | `gold.mart_weather_impact`, Weather dashboard |

## Quick start

```bash
cp .env.example .env
docker compose up -d --build
# Airflow  http://localhost:8080     Metabase  http://localhost:3000
```

No API keys are needed. Details, MinIO, OpenSky account and demo mode: [docs/setup.md](docs/setup.md).

Local, without Docker:

```bash
pip install -e ".[dev]"
skyflow run-all --demo --skip-warehouse      # real reference data + labelled synthetic flights
pytest
```

## Tech stack

| Component | Technology |
|---|---|
| Language | Python 3.11+ |
| Workflow | Apache Airflow 3.4 (TaskFlow, Asset-driven scheduling) |
| Storage | Parquet lake on local disk (default) or MinIO (`SKYFLOW__STORAGE__BACKEND=minio`) |
| Database | PostgreSQL 16 (warehouse + Airflow/Metabase metadata) |
| Analytics | DuckDB (dbt-duckdb engine, gold build) |
| Transformations | dbt 1.x (staging → core star schema → marts, 51 tests) |
| Validation | Great Expectations 1.x (bronze and silver gates) |
| Dashboard | Metabase, provisioned from YAML |
| Containers | Docker Compose (optional profiles below) |
| Testing | pytest (85 tests incl. Postgres load, DAG integrity, real Kafka and Spark) |
| CI | GitHub Actions: lint → tests, Kafka, Spark, DAGs, Terraform → Docker build → dbt (Parquet + Delta) → docs → publish |

## Stretch goals (all built)

| Goal | How to use it | Docs |
|---|---|---|
| Kafka streaming of OpenSky states | `docker compose --profile streaming up -d` | [streaming](docs/streaming.md) |
| Spark for historical data | `make spark-backfill` | [lakehouse](docs/lakehouse.md#spark-historical-backfill) |
| Delta Lake tables (MERGE, time travel) | `SKYFLOW__STORAGE__TABLE_FORMAT=delta` | [lakehouse](docs/lakehouse.md) |
| Superset alongside Metabase | `make superset` | [superset](docs/superset.md) |
| ML features + delay model | DAG 8 / `skyflow ml` | [ml](docs/ml.md) |
| Prometheus + Grafana monitoring | `--profile monitoring`, `SKYFLOW_MONITORING=true` | [monitoring](docs/monitoring.md) |
| Lineage with OpenLineage / Marquez | `--profile lineage`, `OPENLINEAGE_URL=http://marquez:5000` | [lineage](docs/lineage.md) |
| Terraform (AWS) | `infra/terraform` | [deployment](docs/deployment_aws.md) |

Extra Python packages come as pip extras: `pip install -e ".[all]"` (delta, ml, streaming,
lineage), plus `[spark]` to run the Spark job outside its containers.

## Repository layout

```
skyflow/
├── airflow/            Airflow notes (runtime config lives in docker-compose.yml)
├── dags/               8 DAGs + shared Assets (_common.py)
├── docker/             Airflow + Superset images, Postgres init, monitoring configs
├── configs/            settings.yaml, Great Expectations suites
├── scripts/            data-dictionary generator
├── src/                python package `skyflow`
│   ├── ingestion/      OurAirports, OpenFlights, OpenSky, NOAA, synthetic demo generator
│   ├── validation/     Great Expectations runner
│   ├── transformation/ silver cleaning, airport-code resolver
│   ├── warehouse/      dbt runner, Postgres/Parquet publisher
│   ├── dashboard/      Metabase + Superset provisioning
│   ├── ml/             delay-prediction model
│   ├── streaming/      Kafka producer/consumer
│   └── utils/          config, storage (local/MinIO/S3, Parquet/Delta), HTTP, metrics, lineage
├── data/               bronze/ silver/ gold/ (+ quarantine/, quality/) — git-ignored
├── dbt/                staging, intermediate, core (facts/dims), analytics marts, ml features, tests
├── spark_jobs/         Spark backfill of OpenSky historical flight lists
├── infra/terraform/    AWS deployment (VPC, S3, RDS, ECR, EC2)
├── tests/              pytest suite + fixtures
├── docs/               architecture, setup, API, data quality, data dictionary, dashboards
├── dashboards/         Metabase dashboards as code
├── notebooks/          exploration notebook
└── docker-compose.yml
```

## Gold layer

Facts: `fact_flights`, `fact_weather`, `fact_delay`, `fact_routes`, `fact_flight_positions`.
Dimensions: `dim_airport`, `dim_country`, `dim_airline`, `dim_aircraft`, `dim_time`.
See the [star schema](docs/architecture.md#star-schema) and [data dictionary](docs/data_dictionary.md).

**Delay** is estimated (OpenSky has no schedules): actual block time minus the route's median.
See [How delay is measured](docs/architecture.md#how-delay-is-measured).

## Data sources and licences

| Source | Licence / terms |
|---|---|
| [OpenSky Network](https://opensky-network.org) | Free for research and non-commercial use; cite OpenSky |
| [OurAirports](https://ourairports.com/data/) | Public domain |
| [OpenFlights](https://openflights.org/data.php) | Open Database License (routes data last updated 2014) |
| [NOAA Aviation Weather Center](https://aviationweather.gov/data/api/) | US government, public |
