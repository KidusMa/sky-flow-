# Monitoring: Prometheus + Grafana

```bash
# .env
SKYFLOW_MONITORING=true            # turns on Airflow's StatsD metrics
SKYFLOW_STATSD_HOST=statsd-exporter

docker compose --profile monitoring up -d
```

Grafana: <http://localhost:3001> (admin / `GRAFANA_ADMIN_PASSWORD`, default `admin`) → folder
**SkyFlow** → **SkyFlow Pipeline Health**. Prometheus: <http://localhost:9090>.

![Grafana pipeline health](screenshots/stretch/grafana_pipeline_health.png)

## How metrics flow

```mermaid
flowchart LR
    AF[Airflow scheduler / workers] -- StatsD UDP --> SE[statsd-exporter :9102]
    SK[skyflow package<br/>ingest, silver, GX, dbt, loader] -- DogStatsD UDP --> SE
    PG[(PostgreSQL)] --> PE[postgres-exporter :9187]
    SE & PE --> P[Prometheus :9090<br/>alerts.yml]
    P --> G[Grafana :3001]
```

`docker/monitoring/statsd_mapping.yml` turns dotted StatsD names into labelled series
(for example `airflow.ti.finish.<dag>.<task>.<state>` becomes
`airflow_ti_finish_total{dag_id,task_id,state}`). SkyFlow's own metrics use DogStatsD tags and
come out as `skyflow_<name>{...}`. `src/utils/metrics.py` sends them only when
`SKYFLOW_STATSD_HOST` is set, and a send failure never fails a task.

| Metric | Emitted by | Labels |
|---|---|---|
| `skyflow_rows_ingested`, `skyflow_last_ingest_timestamp` | bronze writes, Kafka consumer | `dataset` |
| `skyflow_silver_rows`, `skyflow_rows_rejected` | silver build | `entity`, `reason` |
| `skyflow_validation_failed_expectations`, `skyflow_validation_critical_failures` | Great Expectations gates | `dataset`, `gate` |
| `skyflow_opensky_remaining_credits` | OpenSky client (`X-Rate-Limit-Remaining`) | |
| `skyflow_dbt_duration`, `skyflow_dbt_failures` | dbt runner | `command`, `status` |
| `skyflow_warehouse_rows`, `skyflow_warehouse_last_load_timestamp`, `skyflow_warehouse_latest_flight_timestamp` | Postgres loader | `table` |
| `skyflow_stream_messages_produced` / `_consumed` | Kafka producer / consumer | |

## Alerts (`docker/monitoring/alerts.yml`)

| Alert | Fires when |
|---|---|
| AirflowSchedulerDown | no scheduler heartbeat for 5 minutes |
| AirflowTaskFailures | any task failed in the last hour (per DAG) |
| DagImportErrors | a DAG file fails to import |
| FlightDataStale | no state vectors ingested for 3 hours |
| WarehouseStale | no warehouse load for 26 hours |
| OpenSkyCreditsLow | fewer than 40 OpenSky credits left |
| CriticalValidationFailure | a critical expectation failed |
| PostgresDown | postgres-exporter cannot reach the database |

Alerts show in Prometheus (<http://localhost:9090/alerts>) and Grafana. To get notified, add an
Alertmanager, or a Grafana contact point (Slack, email or PagerDuty).

Verified in Docker: all three scrape targets are up, Airflow 3.4 metrics arrive, 8 rules load, and
a test value of 35 credits fired `OpenSkyCreditsLow`.
