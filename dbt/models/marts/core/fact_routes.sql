-- Published routes (OpenFlights) enriched with geography and observed traffic (OpenSky).
with routes as (
    select * from {{ ref('stg_routes') }}
),
ap as (
    select airport_key, airport_code, latitude, longitude, country_key from {{ ref('dim_airport') }}
),
observed as (
    select airline_key, departure_airport_key, arrival_airport_key, count(*) as observed_flights
    from {{ ref('fact_flights') }}
    group by 1, 2, 3
)
select
    r.route_id                                         as route_key,
    coalesce(al.airline_key, -1)                       as airline_key,
    src.airport_key                                    as source_airport_key,
    dst.airport_key                                    as destination_airport_key,
    r.airline_code,
    r.source_airport_code,
    r.destination_airport_code,
    r.is_codeshare,
    r.stops,
    r.equipment,
    round({{ haversine_km('src.latitude', 'src.longitude', 'dst.latitude', 'dst.longitude') }}, 1) as distance_km,
    src.country_key <> dst.country_key                 as is_international,
    coalesce(o.observed_flights, 0)                    as observed_flights
from routes r
join ap src on src.airport_code = r.source_airport_code
join ap dst on dst.airport_code = r.destination_airport_code
left join {{ ref('dim_airline') }} al on al.airline_key = r.airline_id
left join observed o
  on o.airline_key = al.airline_key
 and o.departure_airport_key = src.airport_key
 and o.arrival_airport_key = dst.airport_key
