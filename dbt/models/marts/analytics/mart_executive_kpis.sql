select
    (select count(*) from {{ ref('fact_flights') }})                                            as total_flights,
    (select count(distinct aircraft_key) from {{ ref('fact_flight_positions') }}
      where snapshot_ts = (select max(snapshot_ts) from {{ ref('fact_flight_positions') }}))     as active_aircraft_latest_snapshot,
    (select count(distinct aircraft_key) from {{ ref('fact_flights') }})                        as aircraft_seen,
    (select count(distinct airline_key) from {{ ref('fact_flights') }} where airline_key <> -1) as airlines_flying,
    (select count(*) from {{ ref('dim_airline') }} where is_active)                             as airlines_in_catalog,
    (select count(distinct k) from (
        select departure_airport_key k from {{ ref('fact_flights') }}
        union select arrival_airport_key from {{ ref('fact_flights') }}) where k <> -1)          as airports_served,
    (select count(*) from {{ ref('dim_airport') }} where airport_key <> -1)                      as airports_in_catalog,
    (select count(distinct departure_country_key) from {{ ref('fact_flights') }})               as countries_served,
    (select count(*) from {{ ref('fact_routes') }})                                             as published_routes,
    (select round(avg(delay_minutes), 1) from {{ ref('fact_delay') }})                          as avg_delay_minutes,
    (select round(100.0 * avg(case when is_delayed then 1 else 0 end), 1) from {{ ref('fact_delay') }}) as pct_flights_delayed
