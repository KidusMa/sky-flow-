# Setup guide

## Prerequisites

* Docker with Compose v2.24+ (8 GB RAM for Docker is comfortable: Airflow + Metabase + Postgres)
* Optional for local development: Python 3.11–3.13

## 1. Start the platform

```bash
cp .env.example .env            # change passwords before sharing the machine
docker compose up -d --build    # first build takes a few minutes
```

| Service | URL | Login |
|---|---|---|
| Airflow 3 | http://localhost:8080 | none (local dev: everyone is admin, see note below) |
| Metabase | http://localhost:3000 | `METABASE_ADMIN_EMAIL` / `METABASE_ADMIN_PASSWORD` from `.env` (created by DAG 7) |
| PostgreSQL | localhost:`POSTGRES_HOST_PORT` (5432) | warehouse `skyflow` / `WAREHOUSE_PASSWORD`, read-only `bi_reader` |

All DAGs start unpaused. DAG 1 downloads airports on first start; the hourly DAGs begin pulling
OpenSky and NOAA data; validation and silver follow automatically; DAG 6 builds gold daily (trigger
it by hand the first time) and DAG 7 then provisions the dashboards.

> **Auth:** the compose file uses Airflow's SimpleAuthManager with `all_admins` for a laptop.
> Switch to the FAB or an OIDC auth manager before exposing port 8080 anywhere.

## Optional profiles

Each stretch-goal service sits behind a compose profile, so the default stack stays small.
Combine them freely: `docker compose --profile monitoring --profile superset up -d`.

| Profile | Adds | URL | Extra `.env` | Guide |
|---|---|---|---|---|
| `monitoring` | statsd-exporter, Prometheus, Grafana, postgres-exporter | http://localhost:3001, :9090 | `SKYFLOW_MONITORING=true`, `SKYFLOW_STATSD_HOST=statsd-exporter` | [monitoring](monitoring.md) |
| `streaming` | Kafka, OpenSky producer, bronze consumer | localhost:29092 | optional `SKYFLOW__STREAMING__STATES_VIA_STREAM=true` | [streaming](streaming.md) |
| `lineage` | Marquez API + UI | http://localhost:3002, :5000 | `OPENLINEAGE_URL=http://marquez:5000`, `OPENLINEAGE_DISABLED=false` | [lineage](lineage.md) |
| `superset` | Superset + one-shot provisioner | http://localhost:8088 | `SUPERSET_ADMIN_PASSWORD`, `SUPERSET_SECRET_KEY` | [superset](superset.md) |
| `spark` | Spark master, worker, backfill job | http://localhost:8081 | none | [lakehouse](lakehouse.md) |
| `minio` | S3-compatible lake storage | http://localhost:9001 | see below | |

Delta Lake needs no profile: set `SKYFLOW__STORAGE__TABLE_FORMAT=delta`. Running everything at once
(`make up-all`) wants about 12 GB of RAM for Docker.

## 2. Optional: OpenSky account (more API credits)

Anonymous access works out of the box (400 credits/day; the hourly DAG uses about 100). A free
account gives 4,000/day and an hour of state history. Create an API client at
opensky-network.org, then set `OPENSKY_CLIENT_ID` and `OPENSKY_CLIENT_SECRET` in `.env` and
`docker compose up -d`.

## 3. Optional: MinIO instead of local Parquet

```bash
# in .env
SKYFLOW__STORAGE__BACKEND=minio
docker compose --profile minio up -d
```

MinIO's community edition is now source-only and `minio/minio` is no longer published on
Docker Hub, so set `MINIO_IMAGE` to an image you trust (your own build or internal registry).

The lake moves to bucket `skyflow` (same `bronze/silver/gold` layout); dbt automatically reads
silver through DuckDB's `httpfs` (`minio` target). MinIO console: http://localhost:9001.

## 4. Demo data without the live APIs

If OpenSky or NOAA are unreachable (firewall, rate limit) you can still exercise the whole chain:

```bash
docker compose exec airflow-scheduler skyflow demo-data --days 7
docker compose exec airflow-scheduler skyflow silver --days-back 7
docker compose exec airflow-scheduler airflow dags trigger skyflow_06_dbt_gold
```

Demo flights are generated on top of the **real** airports, airlines and routes, and every row is
tagged `_source = synthetic://skyflow-demo`. Remove them with `skyflow purge-synthetic`.

## 5. Local development (no Docker)

```bash
python -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"
skyflow run-all --demo --skip-warehouse   # bronze -> silver -> gold DuckDB in ./data
pytest                                     # Postgres test runs when SKYFLOW_TEST_PG_URL is set
ruff check . && ruff format --check .
python scripts/generate_data_dictionary.py # refresh docs/data_dictionary.md
mkdocs serve                               # docs site at http://localhost:8000
```

Explore the warehouse directly with DuckDB:

```python
import duckdb
con = duckdb.connect("data/gold/skyflow.duckdb", read_only=True)
con.sql("select * from gold.mart_airport_traffic order by total_movements desc limit 10").show()
```

## Configuration

Everything lives in `configs/settings.yaml`; any key can be overridden with an environment
variable `SKYFLOW__<SECTION>__<KEY>` (e.g. `SKYFLOW__SOURCES__NOAA__STATION_SELECTION__MAX_STATIONS=200`).
Expectation suites: `configs/expectations/suites.yaml`. Dashboards: `dashboards/skyflow_dashboards.yaml`.

## Troubleshooting

| Symptom | Fix |
|---|---|
| `skyflow_02_flights_hourly` retries with `RateLimitExceeded` | Daily OpenSky credits are used up; it resumes when they reset. Add an account or a bounding box (`sources.opensky.bbox`). |
| Validation DAG fails | Open the task log or `data/quality/reports/*.json`; critical expectations list the failing column. |
| Metabase map shows no background tiles | The browser cannot reach the OpenStreetMap tile server (corporate proxy). |
| Port 5432 already used | Set `POSTGRES_HOST_PORT=5433` in `.env`. |
