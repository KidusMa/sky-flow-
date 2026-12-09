#!/usr/bin/env bash
# Migrate the metadata DB, create the admin user once, then serve.
set -euo pipefail
superset db upgrade
superset fab create-admin --username "${SUPERSET_ADMIN_USER:-admin}" --firstname SkyFlow --lastname Admin \
  --email admin@skyflow.local --password "${SUPERSET_ADMIN_PASSWORD:?set SUPERSET_ADMIN_PASSWORD}" || true
superset init
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --worker-class gthread --threads 4 --timeout 120 \
  "superset.app:create_app()"
