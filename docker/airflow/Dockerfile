# SkyFlow runtime: Apache Airflow 3 + the skyflow package, dbt-duckdb and Great Expectations.
ARG AIRFLOW_VERSION=3.4.0
ARG PYTHON_VERSION=3.12
FROM apache/airflow:${AIRFLOW_VERSION}-python${PYTHON_VERSION}

ENV SKYFLOW_HOME=/opt/skyflow \
    PYTHONUNBUFFERED=1

USER root
RUN mkdir -p ${SKYFLOW_HOME} && chown -R airflow:0 ${SKYFLOW_HOME}
USER airflow

COPY --chown=airflow:0 pyproject.toml README.md ${SKYFLOW_HOME}/
COPY --chown=airflow:0 src ${SKYFLOW_HOME}/src
# Install against Airflow's constraints so the package never upgrades Airflow's own pins
# Extras: Delta Lake, ML (scikit-learn), Kafka streaming and OpenLineage (+ Airflow's OpenLineage provider)
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" "${SKYFLOW_HOME}[all]" \
    apache-airflow-providers-openlineage

COPY --chown=airflow:0 configs ${SKYFLOW_HOME}/configs
COPY --chown=airflow:0 dbt ${SKYFLOW_HOME}/dbt
COPY --chown=airflow:0 dashboards ${SKYFLOW_HOME}/dashboards
COPY --chown=airflow:0 dags /opt/airflow/dags

# dbt dependencies/packages are not used; parse the project once so errors surface at build time
RUN cd ${SKYFLOW_HOME}/dbt && SKYFLOW_DUCKDB_PATH=/tmp/parse.duckdb dbt parse --profiles-dir . > /dev/null \
    && rm -rf target logs /tmp/parse.duckdb
WORKDIR ${SKYFLOW_HOME}
