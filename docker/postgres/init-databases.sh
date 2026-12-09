#!/bin/bash
# Idempotent: creates roles and databases for Airflow, Metabase, Superset, Marquez and the SkyFlow
# warehouse. Runs on every `up` via the db-bootstrap service, against the compose Postgres or RDS.
set -euo pipefail
export PGHOST="${PGHOST:-}" PGUSER="${POSTGRES_USER:-postgres}"

# wait for the server (and Docker's DNS) instead of failing on the first try
for i in $(seq 1 30); do
  pg_isready -q -d postgres && break
  echo "waiting for PostgreSQL at ${PGHOST:-local socket} ($i/30)"; sleep 2
done

ensure() {  # ensure <role> <password> <database>
  psql -v ON_ERROR_STOP=1 -tA <<-SQL
    SELECT 'CREATE ROLE $1 LOGIN PASSWORD ''$2''' WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$1')\gexec
    -- managed Postgres (RDS) admins are not superusers: join the role so we may hand it a database
    SELECT 'GRANT $1 TO ' || quote_ident(current_user) || ' WITH SET TRUE' WHERE NOT pg_has_role(current_user, '$1', 'SET')\gexec
    SELECT 'CREATE DATABASE $3 OWNER $1' WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = '$3')\gexec
SQL
}

ensure airflow  "${AIRFLOW_DB_PASSWORD:-airflow}"   airflow
ensure metabase "${METABASE_DB_PASSWORD:-metabase}" metabase
ensure superset "${SUPERSET_DB_PASSWORD:-superset}" superset
ensure marquez  "${MARQUEZ_DB_PASSWORD:-marquez}"   marquez
ensure skyflow  "${WAREHOUSE_PASSWORD:-skyflow}"    warehouse

psql -v ON_ERROR_STOP=1 -tA <<-SQL
  SELECT 'CREATE ROLE bi_reader LOGIN PASSWORD ''${BI_READER_PASSWORD:-bi_reader}'''
  WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader')\gexec
SQL
psql -v ON_ERROR_STOP=1 --dbname warehouse <<-SQL
  CREATE SCHEMA IF NOT EXISTS gold AUTHORIZATION skyflow;
  ALTER DEFAULT PRIVILEGES FOR ROLE skyflow GRANT SELECT ON TABLES TO bi_reader;
  GRANT CONNECT ON DATABASE warehouse TO bi_reader;
SQL
echo "databases ready"
