-- Which countries have the most flights?
select c.country_key, c.country_name, c.continent_name,
       count(*)                                                    as departures,
       count(*) filter (where f.is_domestic)                       as domestic_departures,
       count(*) filter (where not f.is_domestic)                   as international_departures,
       count(distinct f.departure_airport_key)                     as active_airports,
       count(distinct f.airline_key)                               as active_airlines
from {{ ref('fact_flights') }} f
join {{ ref('dim_country') }} c on c.country_key = f.departure_country_key
group by 1, 2, 3
