"""Publish the gold star schema from DuckDB to the PostgreSQL warehouse (and to gold Parquet).

Load strategy: copy every gold relation into a fresh ``<schema>__loading`` schema with COPY, add
keys and indexes, then swap schemas in one transaction. Dashboards never see a half-loaded schema
and a failed load leaves the previous version in place.
"""

from __future__ import annotations

import io
import os
import re
import time
from typing import Any

import duckdb
from skyflow.utils import metrics
from skyflow.utils.config import load_settings, resolve_path
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake

log = get_logger(__name__)

PRIMARY_KEYS = {
    "dim_airport": "airport_key",
    "dim_airline": "airline_key",
    "dim_aircraft": "aircraft_key",
    "dim_country": "country_key",
    "dim_time": "time_key",
    "fact_flights": "flight_id",
    "fact_delay": "flight_id",
    "fact_weather": "weather_key",
    "fact_routes": "route_key",
    "fact_flight_positions": "position_key",
}
FACT_AND_DIM_TABLES = list(PRIMARY_KEYS)
FOREIGN_KEYS = [  # (table, column, ref_table, ref_column)
    ("fact_flights", "time_key", "dim_time", "time_key"),
    ("fact_flights", "departure_airport_key", "dim_airport", "airport_key"),
    ("fact_flights", "arrival_airport_key", "dim_airport", "airport_key"),
    ("fact_flights", "airline_key", "dim_airline", "airline_key"),
    ("fact_flights", "aircraft_key", "dim_aircraft", "aircraft_key"),
    ("fact_delay", "flight_id", "fact_flights", "flight_id"),
    ("fact_weather", "airport_key", "dim_airport", "airport_key"),
    ("fact_weather", "time_key", "dim_time", "time_key"),
    ("fact_routes", "airline_key", "dim_airline", "airline_key"),
    ("fact_routes", "source_airport_key", "dim_airport", "airport_key"),
    ("fact_routes", "destination_airport_key", "dim_airport", "airport_key"),
    ("fact_flight_positions", "time_key", "dim_time", "time_key"),
    ("fact_flight_positions", "airline_key", "dim_airline", "airline_key"),
    ("dim_airport", "country_key", "dim_country", "country_key"),
    ("dim_airline", "country_key", "dim_country", "country_key"),
]
INDEXES = [
    ("fact_flights", "departure_airport_key"),
    ("fact_flights", "arrival_airport_key"),
    ("fact_flights", "airline_key"),
    ("fact_flights", "aircraft_key"),
    ("fact_flights", "time_key"),
    ("fact_delay", "departure_airport_key"),
    ("fact_weather", "airport_key"),
    ("fact_flight_positions", "time_key"),
    ("fact_routes", "airline_key"),
]


def pg_type(duck_type: str) -> str:
    t = duck_type.upper()
    if t.startswith("DECIMAL"):
        return t.replace("DECIMAL", "NUMERIC")
    mapping = {
        "VARCHAR": "TEXT",
        "BOOLEAN": "BOOLEAN",
        "TINYINT": "SMALLINT",
        "SMALLINT": "SMALLINT",
        "INTEGER": "INTEGER",
        "BIGINT": "BIGINT",
        "HUGEINT": "NUMERIC(38,0)",
        "UBIGINT": "NUMERIC(20,0)",
        "UINTEGER": "BIGINT",
        "USMALLINT": "INTEGER",
        "UTINYINT": "SMALLINT",
        "DOUBLE": "DOUBLE PRECISION",
        "FLOAT": "REAL",
        "DATE": "DATE",
        "TIMESTAMP": "TIMESTAMP",
        "TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
        "TIME": "TIME",
        "INTERVAL": "INTERVAL",
        "UUID": "UUID",
    }
    return mapping.get(t, "TEXT")


def _ident(name: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
        raise ValueError(f"unsafe identifier {name!r}")
    return f'"{name}"'


def gold_relations(con: duckdb.DuckDBPyConnection, schema: str = "gold") -> list[str]:
    rows = con.execute(
        "select table_name from information_schema.tables where table_schema = ? order by 1", [schema]
    ).fetchall()
    return [r[0] for r in rows]


def _pg_connect(url: str):
    import psycopg2

    return psycopg2.connect(url.replace("postgresql+psycopg2://", "postgresql://"))


def load_gold_to_postgres(
    pg_url: str | None = None, duckdb_path: str | None = None, schema: str | None = None
) -> dict[str, int]:
    settings = load_settings()
    wh = settings["warehouse"]
    pg_url = pg_url or os.environ.get(wh.get("postgres_url_env", "SKYFLOW_WAREHOUSE_URL"))
    if not pg_url:
        raise RuntimeError("warehouse URL missing: set SKYFLOW_WAREHOUSE_URL")
    schema = schema or wh.get("schema", "gold")
    staging = f"{schema}__loading"
    duck = duckdb.connect(str(resolve_path(duckdb_path or wh["duckdb_path"])), read_only=True)
    duck.execute("SET TimeZone = 'UTC'")
    relations = gold_relations(duck)
    counts: dict[str, int] = {}
    pg = _pg_connect(pg_url)
    try:
        with pg, pg.cursor() as cur:
            cur.execute(f"DROP SCHEMA IF EXISTS {_ident(staging)} CASCADE; CREATE SCHEMA {_ident(staging)}")
            for rel in relations:
                cols = duck.execute(
                    "select column_name, data_type from information_schema.columns "
                    "where table_schema = 'gold' and table_name = ? order by ordinal_position",
                    [rel],
                ).fetchall()
                ddl = ", ".join(f"{_ident(c)} {pg_type(t)}" for c, t in cols)
                cur.execute(f"CREATE TABLE {_ident(staging)}.{_ident(rel)} ({ddl})")
                buf = io.StringIO()
                df = duck.execute(f"select * from gold.{_ident(rel)}").df()
                df.to_csv(buf, index=False, header=False, na_rep="\\N")
                buf.seek(0)
                cur.copy_expert(
                    f"COPY {_ident(staging)}.{_ident(rel)} FROM STDIN WITH (FORMAT csv, NULL '\\N')", buf
                )
                counts[rel] = len(df)
                log.info("loaded %s rows into %s.%s", len(df), staging, rel)
            for table, pk in PRIMARY_KEYS.items():
                if table in counts:
                    cur.execute(
                        f"ALTER TABLE {_ident(staging)}.{_ident(table)} ADD PRIMARY KEY ({_ident(pk)})"
                    )
            for table, col, ref, ref_col in FOREIGN_KEYS:
                if table in counts and ref in counts:
                    cur.execute(
                        f"ALTER TABLE {_ident(staging)}.{_ident(table)} ADD CONSTRAINT "
                        f"{_ident(f'fk_{table}_{col}')} FOREIGN KEY ({_ident(col)}) "
                        f"REFERENCES {_ident(staging)}.{_ident(ref)} ({_ident(ref_col)})"
                    )
            for table, col in INDEXES:
                if table in counts:
                    cur.execute(f"CREATE INDEX ON {_ident(staging)}.{_ident(table)} ({_ident(col)})")
            # atomic swap
            cur.execute(f"DROP SCHEMA IF EXISTS {_ident(schema)} CASCADE")
            cur.execute(f"ALTER SCHEMA {_ident(staging)} RENAME TO {_ident(schema)}")
            for rel in counts:
                cur.execute(f"ANALYZE {_ident(schema)}.{_ident(rel)}")
            # the swap drops grants: give the read-only BI role (Superset, analysts) access again
            cur.execute("SELECT 1 FROM pg_roles WHERE rolname = 'bi_reader'")
            if cur.fetchone():
                cur.execute(f"GRANT USAGE ON SCHEMA {_ident(schema)} TO bi_reader")
                cur.execute(f"GRANT SELECT ON ALL TABLES IN SCHEMA {_ident(schema)} TO bi_reader")
            if "fact_flights" in counts:
                cur.execute(
                    f"SELECT extract(epoch from max(departure_ts)) FROM {_ident(schema)}.fact_flights"
                )
                latest = cur.fetchone()[0]
                if latest:
                    metrics.gauge("warehouse_latest_flight_timestamp", float(latest))
    finally:
        pg.close()
        duck.close()
    for rel, n in counts.items():
        metrics.gauge("warehouse_rows", n, table=rel)
    metrics.gauge("warehouse_last_load_timestamp", time.time())
    return counts


def export_gold_parquet(lake: Lake, duckdb_path: str | None = None) -> list[str]:
    """Mirror gold tables to the lake (data/gold/<table>/) for notebooks, Spark or other engines."""
    settings = load_settings()
    duck = duckdb.connect(
        str(resolve_path(duckdb_path or settings["warehouse"]["duckdb_path"])), read_only=True
    )
    try:
        paths = []
        for rel in gold_relations(duck):
            df = duck.execute(f"select * from gold.{_ident(rel)}").df()
            paths.append(lake.write(df, "gold", rel, mode="overwrite", basename=f"{rel}.parquet"))
        return paths
    finally:
        duck.close()


def warehouse_summary(pg_url: str, schema: str = "gold") -> dict[str, Any]:
    pg = _pg_connect(pg_url)
    try:
        with pg.cursor() as cur:
            cur.execute("select table_name from information_schema.tables where table_schema = %s", [schema])
            return {"tables": sorted(r[0] for r in cur.fetchall())}
    finally:
        pg.close()
