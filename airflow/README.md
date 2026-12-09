# Airflow

Airflow 3.4 runs from `docker/airflow/Dockerfile` (official image + the `skyflow` package). Runtime
configuration is set through environment variables in `docker-compose.yml` (LocalExecutor,
Postgres metadata DB, `opensky` pool with 1 slot created by `airflow-init`). DAG code is in `../dags`.
