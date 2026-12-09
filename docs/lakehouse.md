# Lakehouse: Delta Lake tables and Spark backfill

## Delta Lake silver tables

Silver can be stored as plain Parquet (default) or as **Delta Lake** tables (via `delta-rs`, no
JVM needed):

```bash
# .env
SKYFLOW__STORAGE__TABLE_FORMAT=delta
```

| | Parquet | Delta |
|---|---|---|
| Event tables (`flights`, `flight_states`, `weather`) | daily partitions overwritten | **MERGE** on the natural key, partitioned by `event_date` |
| Reference tables | overwritten | overwritten (each run is a new table version) |
| Re-running a day | replaces the partition | upserts: no duplicates, late data merged in |
| History | none | `lake.delta_history(...)`, time travel `lake.read_delta(..., version=n)` |
| Works on | local, MinIO, S3 | local, MinIO, S3 (safe concurrent commits through conditional writes; no DynamoDB lock table) |

Merge keys: `flights` → `flight_id`; `flight_states` → `icao24, snapshot_ts`;
`weather` → `station_icao, observed_at`.

dbt reads the same tables through the dbt-duckdb `delta` plugin (source `silver_delta`). The
`silver_source()` macro picks Parquet or Delta from `SKYFLOW_TABLE_FORMAT`, which
`skyflow.warehouse.dbt_runner` sets automatically. The plugin is not thread-safe, so dbt runs with
`--threads 1` in Delta mode.

```python
from skyflow.utils.storage import build_lake
lake = build_lake()
lake.delta_history("silver", "flights")[:3]            # MERGE, MERGE, WRITE ...
lake.read_delta("silver", "flights", version=0)        # the table as first written
```

## Spark: historical backfill

The hourly API only covers recent flights. `spark_jobs/historical_flights.py` loads OpenSky's
public monthly *flightlist* CSVs (for example the 2019–2022 dataset on Zenodo, millions of rows
per month) into silver `flights_history`. Its schema matches silver `flights`, so
`stg_flights` simply unions the two and keeps one row per `flight_id`.

```bash
# put the CSV(.gz) files in data/raw/opensky_history/, then
make spark-backfill
# or with options
docker compose --profile spark run --rm spark-backfill \
  --input /opt/skyflow/data/raw/opensky_history --output /opt/skyflow/data/silver/flights_history --format delta
```

- Same cleaning rules as the Python silver step (lower-case `icao24`, upper-case trimmed codes,
  `lastseen > firstseen`, duration under 24 hours, duplicate rows removed).
- `flight_id = md5(icao24 | firstseen)` uses exactly the same formatting as Python's `stable_id`,
  so a flight seen both by the API and by the backfill is counted once (a test checks this).
- Delta output uses MERGE, so re-running a month is safe. Parquet output uses dynamic partition
  overwrite.
- Measured locally: 2 million rows in 50 s to Parquet and 79 s to Delta (`local[*]`, 4 cores).
  `spark_jobs/make_sample_flightlist.py` generates test input.

Spark UI: <http://localhost:8081>.
