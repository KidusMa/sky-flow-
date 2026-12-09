-- Which airports have the most traffic / highest delays?
with movements as (
    select departure_airport_key as airport_key, 1 as departures, 0 as arrivals from {{ ref('fact_flights') }}
    union all
    select arrival_airport_key, 0, 1 from {{ ref('fact_flights') }}
),
traffic as (
    select airport_key, sum(departures) as departures, sum(arrivals) as arrivals,
           sum(departures) + sum(arrivals) as total_movements
    from movements where airport_key <> -1 group by 1
),
delays as (
    select departure_airport_key as airport_key,
           round(avg(delay_minutes), 1) as avg_departure_delay_minutes,
           round(100.0 * avg(case when is_delayed then 1 else 0 end), 1) as pct_delayed
    from {{ ref('fact_delay') }} group by 1
)
select a.airport_key, a.airport_code, a.icao_code, a.airport_name, a.municipality, c.country_name,
       c.continent_name, a.latitude, a.longitude,
       t.departures, t.arrivals, t.total_movements,
       d.avg_departure_delay_minutes, d.pct_delayed
from traffic t
join {{ ref('dim_airport') }} a using (airport_key)
join {{ ref('dim_country') }} c on c.country_key = a.country_key
left join delays d using (airport_key)
