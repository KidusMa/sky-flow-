# Apache Superset next to Metabase (compose profile "superset"). Metadata lives in the shared
# PostgreSQL (database "superset"); dashboards are provisioned by `skyflow superset`.
FROM apache/superset:6.1.0

USER root
# The official image ships no database drivers; add the PostgreSQL one into Superset's venv.
RUN uv pip install --python /app/.venv/bin/python --no-cache psycopg2-binary
COPY docker/superset/superset_config.py /app/pythonpath/superset_config.py
COPY --chmod=755 docker/superset/start.sh /app/docker/skyflow-start.sh
USER superset

ENTRYPOINT ["/app/docker/skyflow-start.sh"]
