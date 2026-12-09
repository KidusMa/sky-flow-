# Architecture

## System architecture

```mermaid
flowchart LR
    subgraph Sources["Free data sources"]
        OS[OpenSky Network API<br/>state vectors + flights]
        OA[OurAirports CSV<br/>airports, countries]
        OF[OpenFlights<br/>airlines, routes, aircraft]
        NO[NOAA AWC METAR API<br/>weather]
    end
    subgraph Orchestration["Airflow 3 (Docker Compose)"]
        D1[DAG 1 airports monthly]
        D2[DAG 2 flights hourly]
        D3[DAG 3 weather hourly]
        D4[DAG 4 validation]
        D5[DAG 5 silver]
        D6[DAG 6 dbt gold daily]
        D7[DAG 7 dashboards]
        D8[DAG 8 ML features]
    end
    subgraph Lake["Lake (local Parquet by default, MinIO optional)"]
        B[(Bronze<br/>raw, as received<br/>year/month/day)]
        S[(Silver<br/>clean, typed, deduped)]
        Q[(Quarantine +<br/>quality results)]
        G[(Gold Parquet)]
    end
    OA & OF --> D1 --> B
    OS --> D2 --> B
    NO --> D3 --> B
    B --> D4 -->|Great Expectations<br/>bronze gate| D5 --> S
    D5 -->|rejected rows| Q
    S --> D6 -->|dbt-duckdb<br/>star schema + tests| DK[(DuckDB<br/>analytics engine)]
    DK --> G
    DK -->|COPY + atomic schema swap| PG[(PostgreSQL<br/>warehouse, schema gold)]
    PG --> D7 --> MB[Metabase dashboards]
    PG -.-> SS[Superset<br/>optional]
    DK --> D8 -->|features + model| G
    OS -.->|streaming profile| K[[Kafka]] -.-> B
    H[OpenSky flightlist<br/>history CSVs] -.->|Spark backfill| S
```

Dotted lines are optional profiles. Across the whole stack, Airflow and the `skyflow` package send
metrics to Prometheus/Grafana ([monitoring](monitoring.md)) and lineage events to Marquez
([lineage](lineage.md)). Silver can be stored as Delta Lake tables ([lakehouse](lakehouse.md)),
and `infra/terraform` deploys everything to AWS ([deployment](deployment_aws.md)).

## Data flow

```mermaid
sequenceDiagram
    participant API as Source API / file
    participant Bronze
    participant GX as Great Expectations
    participant Silver
    participant dbt as dbt (DuckDB)
    participant PG as PostgreSQL
    participant MB as Metabase
    API->>Bronze: raw rows + _source, _ingested_at, _batch_id (Parquet, Hive partitions)
    Bronze->>GX: standardised frame (typed, nothing dropped), tolerant "mostly" thresholds
    GX-->>Bronze: critical failure stops the chain
    Bronze->>Silver: clean_*(): dedupe, invalid coords, missing airports, null airlines
    Silver->>Silver: reject_reason rows -> quarantine/
    Silver->>GX: strict gate (mostly = 1.0) on cleaned output
    Silver->>dbt: read_parquet(silver/**) sources
    dbt->>dbt: staging views -> dims/facts -> marts; 51 data tests
    dbt->>PG: load into gold__loading, add PK/FK/indexes, swap to gold
    PG->>MB: sync schema, upsert cards and dashboards
```

## Storage abstraction

`skyflow.utils.storage.Lake` wraps a `pyarrow.fs.FileSystem`:

| Backend | Selected by | Root | URI used by dbt/DuckDB |
|---|---|---|---|
| `local` (default) | `storage.backend: local` | `./data` | `/opt/skyflow/data/silver/...` |
| `minio` | `SKYFLOW__STORAGE__BACKEND=minio` | bucket `skyflow` | `s3://skyflow/silver/...` (httpfs) |

Switching backends needs no code changes: set the env var, start MinIO with
`docker compose --profile minio up -d`, and the dbt `minio` target is chosen automatically.

## Medallion layers

| Layer | Content | Format / layout | Rules |
|---|---|---|---|
| Bronze | Exactly what the source returned (CSV text stays text, `\N` stays `\N`) plus lineage columns | `bronze/<dataset>/year=/month=/day=/<file>.parquet` | append-only |
| Silver | Typed, renamed, unit-converted (ft→m, kt→m/s, statute miles→m, inches→mm), canonical airport codes, deduplicated | reference: one file; events: one file per day (overwrite = idempotent) | invalid rows go to `quarantine/` with `reject_reason` |
| Gold | Star schema + analytics marts | DuckDB `gold` schema, mirrored to `data/gold/<table>/` and PostgreSQL `gold` | dbt tests must pass |

## Star schema

```mermaid
erDiagram
    DIM_AIRPORT ||--o{ FACT_FLIGHTS : "departure / arrival"
    DIM_AIRLINE ||--o{ FACT_FLIGHTS : operates
    DIM_AIRCRAFT ||--o{ FACT_FLIGHTS : flies
    DIM_TIME ||--o{ FACT_FLIGHTS : "departure hour"
    FACT_WEATHER ||--o{ FACT_FLIGHTS : "departure / arrival weather"
    DIM_COUNTRY ||--o{ DIM_AIRPORT : contains
    DIM_COUNTRY ||--o{ DIM_AIRLINE : registered
    FACT_FLIGHTS ||--|| FACT_DELAY : "estimated delay"
    DIM_AIRPORT ||--o{ FACT_WEATHER : observed_at
    DIM_TIME ||--o{ FACT_WEATHER : hour
    DIM_AIRLINE ||--o{ FACT_ROUTES : publishes
    DIM_AIRPORT ||--o{ FACT_ROUTES : "source / destination"
    DIM_TIME ||--o{ FACT_FLIGHT_POSITIONS : snapshot
    DIM_AIRCRAFT ||--o{ FACT_FLIGHT_POSITIONS : reports

    FACT_FLIGHTS {
        text flight_id PK
        int time_key FK
        int departure_airport_key FK
        int arrival_airport_key FK
        int airline_key FK
        text aircraft_key FK
        text departure_weather_key FK
        float duration_minutes
        float distance_km
        float observed_avg_speed_kmh
        bool is_domestic
    }
    FACT_DELAY {
        text flight_id PK
        float expected_duration_minutes
        float delay_minutes
        bool is_delayed
    }
    FACT_WEATHER {
        text weather_key PK
        int airport_key FK
        int time_key FK
        float temperature_c
        float wind_speed_kt
        float visibility_m
        text weather_condition
    }
    FACT_ROUTES {
        text route_key PK
        int airline_key FK
        int source_airport_key FK
        int destination_airport_key FK
        float distance_km
        int observed_flights
    }
    FACT_FLIGHT_POSITIONS {
        text position_key PK
        int time_key FK
        text aircraft_key FK
        float latitude
        float longitude
        float altitude_m
        float velocity_kmh
    }
    DIM_AIRPORT {
        int airport_key PK
        text airport_code
        text icao_code
        text iata_code
        text country_key FK
        float elevation_m
    }
    DIM_AIRLINE {
        int airline_key PK
        text airline_name
        text icao_code
        text country_key FK
    }
    DIM_AIRCRAFT {
        text aircraft_key PK
        text icao_type_code
        text aircraft_model
        text manufacturer
    }
    DIM_COUNTRY {
        text country_key PK
        text country_name
        text continent_name
    }
    DIM_TIME {
        int time_key PK
        timestamp ts_hour
        int hour_of_day
        text day_name
        bool is_weekend
    }
```

`fact_weather` (airport × hour) doubles as the **weather dimension** of the warehouse diagram:
flights point to it through `departure_weather_key` / `arrival_weather_key`.

Unknown members (`-1` / `'-1'` / `'XX'`) keep every foreign key resolvable, so facts never
drop out of inner joins.

### How "delay" is measured

OpenSky publishes no schedules, so `fact_delay` estimates delay as **actual block time minus the
route's median block time** (routes with ≥ 3 observed flights), falling back to a distance model
(800 km/h cruise + 25 min). A flight is *delayed* when it is more than 15 minutes slower than
expected (`delay_threshold_minutes` in `dbt_project.yml`). Treat it as an operational-performance
proxy, not an on-time-performance figure.

## DAG dependency graph

```mermaid
flowchart LR
    D1["01 airports_monthly<br/>@monthly"] -- "Asset bronze/reference" --> D4
    D2["02 flights_hourly<br/>@hourly, pool opensky"] -- "Asset bronze/flights" --> D4
    D3["03 weather_hourly<br/>@hourly"] -- "Asset bronze/weather" --> D4
    D4["04 validation<br/>on any bronze asset"] -- "Asset bronze/validated" --> D5
    D5["05 silver<br/>after validation"] -- "Asset silver" -.-> D6
    D6["06 dbt_gold<br/>@daily: dbt build, export, load Postgres"] -- "Asset gold/warehouse" --> D7
    D7["07 dashboards<br/>after each warehouse load"]
    D6 -- "Asset gold/warehouse" --> D8["08 ml_features<br/>features + delay model"]
```

DAGs 4, 5 and 7 are **data-aware** (Airflow Assets): they run when their upstream data changes,
not on a clock. DAG 6 runs daily on a schedule as specified.
