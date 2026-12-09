-- Which airlines operate the most routes / flights? Fleet size, coverage, utilisation.
with flights as (
    select airline_key, count(*) as flights, count(distinct aircraft_key) as fleet_seen,
           sum(duration_minutes) / 60.0 as block_hours,
           count(distinct departure_airport_key || '-' || arrival_airport_key) as routes_flown
    from {{ ref('fact_flights') }} where airline_key <> -1 group by 1
),
routes as (
    select airline_key, count(*) as published_routes,
           count(distinct source_airport_key) as airports_served,
           count(*) filter (where is_international) as international_routes
    from {{ ref('fact_routes') }} where airline_key <> -1 group by 1
),
delay as (
    select airline_key, round(avg(delay_minutes), 1) as avg_delay_minutes
    from {{ ref('fact_delay') }} group by 1
)
select al.airline_key, al.airline_name, al.iata_code, al.icao_code, al.country_name,
       coalesce(f.flights, 0) as flights, coalesce(f.fleet_seen, 0) as fleet_size_observed,
       round(coalesce(f.block_hours, 0), 1) as block_hours,
       round(f.block_hours / nullif(f.fleet_seen, 0), 2) as block_hours_per_aircraft,
       coalesce(f.routes_flown, 0) as routes_flown,
       coalesce(r.published_routes, 0) as published_routes,
       coalesce(r.airports_served, 0) as airports_served,
       coalesce(r.international_routes, 0) as international_routes,
       d.avg_delay_minutes
from {{ ref('dim_airline') }} al
left join flights f using (airline_key)
left join routes r using (airline_key)
left join delay d using (airline_key)
where f.flights is not null or r.published_routes is not null
