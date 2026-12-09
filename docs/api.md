# API documentation

## External APIs used

| Source | Endpoint | Auth | Limits and how SkyFlow handles them |
|---|---|---|---|
| OpenSky states | `GET https://opensky-network.org/api/states/all[?lamin&lomin&lamax&lomax]` | none, or OAuth2 client credentials | Anonymous 400 credits/day (world call = 4 credits), 10 s resolution. We call once per hour, never faster than `min_seconds_between_calls`, read `X-Rate-Limit-Remaining`, and honour `X-Rate-Limit-Retry-After-Seconds` on 429 (or fail fast to an Airflow retry when the wait exceeds `max_retry_after_seconds`). |
| OpenSky flights | `GET /api/flights/all?begin&end` (unix seconds, ≤ 2 h) | same | Windows > 2 h are split. 404 = no flights. Airports are filled by OpenSky's nightly batch, so we query a window that ended `flights_lag_hours` (24 h) ago. |
| OpenSky aircraft DB | `https://opensky-network.org/datasets/metadata/aircraftDatabase.csv` | none | Optional monthly enrichment (icao24 → type/model). Failure never blocks reference data. |
| OAuth2 token | `POST https://auth.opensky-network.org/auth/realms/opensky-network/protocol/openid-connect/token` | `OPENSKY_CLIENT_ID` / `OPENSKY_CLIENT_SECRET` | Token cached for its lifetime minus 60 s, refreshed on 401. |
| NOAA AWC METAR | `GET https://aviationweather.gov/api/data/metar?ids=...&format=json&hours=2` | none | 100 req/min limit: batches of 100 stations, throttled to 60 req/min. |
| OurAirports | `airports.csv`, `countries.csv` from the official GitHub mirror (two mirrors, tried in order) | none | Monthly. |
| OpenFlights | `airlines.dat`, `routes.dat`, `planes.dat` from GitHub | none | Monthly. Headerless, `\N` = null. |

## Python API

All steps are plain functions in `skyflow.pipelines`, used by both Airflow and the CLI:

| Function | Does |
|---|---|
| `ingest_reference(lake=None, include_registry=None)` | OurAirports + OpenFlights (+ aircraft DB) → bronze |
| `ingest_flights(lake=None, end=None)` | OpenSky states snapshot + flights window → bronze |
| `ingest_weather(lake=None)` | METARs for configured airports → bronze |
| `validate_bronze(day=None, datasets=None)` | GX bronze gate; raises `ValidationFailed` on critical failures |
| `build_silver(day=None, reference=True, days_back=0)` | reference + event silver tables, quarantine, strict silver gate |
| `build_gold(select=None, full_refresh=False)` | `dbt build` (models + tests) in a subprocess |
| `export_gold()` | gold tables → `data/gold/<table>/<table>.parquet` |
| `load_warehouse()` | gold → PostgreSQL with PK/FK/indexes and atomic schema swap |
| `refresh_dashboards()` | Metabase setup/sync + idempotent cards and dashboards |

Lower level building blocks: `skyflow.utils.storage.Lake` (read/write layers), `skyflow.utils.http`
(`RateLimiter`, `request_with_retry`), `skyflow.ingestion.opensky.OpenSkyClient`,
`skyflow.transformation.codes.AirportResolver`, `skyflow.validation.runner.validate_frame`.

## CLI

```text
skyflow ingest reference|flights|weather
skyflow demo-data [--start YYYY-MM-DD] [--days 7] [--flights-per-day 4000]
skyflow purge-synthetic
skyflow validate [--day YYYY-MM-DD]
skyflow silver [--day YYYY-MM-DD] [--days-back N]
skyflow gold [--select dbt-selector] [--full-refresh]
skyflow warehouse
skyflow dashboards
skyflow run-all [--demo] [--days 7] [--skip-warehouse]
```
