-- the same flight can be ingested twice (overlapping windows / re-runs): keep the latest copy
-- live (hourly API) flights plus any bulk history backfilled by the Spark job
with unioned as (
    select flight_id, icao24, callsign, airline_icao, departure_airport_icao, arrival_airport_icao,
           departure_ts, arrival_ts, duration_minutes
    from {{ silver_source('flights') }}
    union all
    select flight_id, icao24, callsign, airline_icao, departure_airport_icao, arrival_airport_icao,
           departure_ts, arrival_ts, duration_minutes
    from {{ silver_source('flights_history') }}
)
select * from unioned
where flight_id is not null
qualify row_number() over (partition by flight_id order by arrival_ts desc) = 1
