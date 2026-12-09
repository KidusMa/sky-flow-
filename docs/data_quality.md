# Data quality

Great Expectations 1.x suites are declared in `configs/expectations/suites.yaml` and run twice:

1. **Bronze gate (DAG 4)** on the standardised bronze frame (typed, nothing dropped). `mostly`
   thresholds tolerate a few bad rows; any failed `critical` expectation fails the DAG so silver is
   not built from broken data.
2. **Silver gate (DAG 5)** on the cleaned output with `mostly = 1.0`.

| Rule from the spec | Where it is enforced |
|---|---|
| No null IDs | `expect_column_values_to_not_be_null` on flight_id, icao24, ident, airline_id, station_icao (critical) |
| Airport exists | `expect_column_values_to_be_in_set` against `silver/airports` for flights, routes, weather |
| Country exists | airports.country_code in `silver/countries`; airports with unknown countries are quarantined |
| Latitude −90..90, longitude −180..180 | airports and flight states (critical); dbt `value_between` on gold |
| Speed > 0, altitude > 0 | airborne state vectors (`row_condition: on_ground == False`) |
| Flight duration > 0 | flights (strict min 0), dbt test on `fact_flights.duration_minutes` |

Silver cleaning also removes duplicates, invalid coordinates, routes with unknown airports and null
airlines; each removed row lands in `data/quarantine/<entity>/` with a `reject_reason`.

Results are written to `data/quality/reports/<timestamp>_<gate>.json` and appended to the Parquet
log `data/quality/validation_results/` for trend analysis.

dbt adds 51 data tests on the gold layer (uniqueness, not-null, every foreign key via
`relationships`, accepted values, value ranges, and two singular tests).
