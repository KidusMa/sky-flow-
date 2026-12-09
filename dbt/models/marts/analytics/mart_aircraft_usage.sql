-- Which aircraft models fly the most? Speed, flight hours, altitude.
select ac.icao_type_code, ac.aircraft_model, ac.manufacturer,
       count(*)                                    as flights,
       count(distinct f.aircraft_key)              as airframes,
       round(sum(f.duration_minutes) / 60.0, 1)    as flight_hours,
       round(avg(f.duration_minutes), 1)           as avg_flight_minutes,
       round(avg(f.distance_km), 0)                as avg_distance_km,
       round(avg(coalesce(f.observed_avg_speed_kmh, f.block_speed_kmh)), 0) as avg_speed_kmh,
       round(avg(f.observed_max_altitude_m), 0)    as avg_max_altitude_m
from {{ ref('fact_flights') }} f
join {{ ref('dim_aircraft') }} ac using (aircraft_key)
group by 1, 2, 3
