-- OpenSky has no published schedules, so delay is estimated as the extra block time versus the
-- route's typical (median) duration. Routes with too few samples fall back to a distance model
-- (cruise 800 km/h + 25 min taxi/climb/descent). Positive = slower than usual.
with f as (
    select * from {{ ref('fact_flights') }}
),
route_norms as (
    select departure_airport_key, arrival_airport_key,
           median(duration_minutes) as median_duration_minutes,
           count(*)                 as route_samples
    from f
    where departure_airport_key <> -1 and arrival_airport_key <> -1
    group by 1, 2
)
select
    f.flight_id,
    f.time_key,
    f.departure_airport_key,
    f.arrival_airport_key,
    f.airline_key,
    f.aircraft_key,
    f.departure_weather_key,
    f.duration_minutes                                        as actual_duration_minutes,
    case when r.route_samples >= {{ var('min_route_samples') }} then r.median_duration_minutes
         when f.distance_km is not null then f.distance_km / 800.0 * 60 + 25 end
                                                              as expected_duration_minutes,
    case when r.route_samples >= {{ var('min_route_samples') }} then 'route_median'
         when f.distance_km is not null then 'distance_model' else 'unavailable' end
                                                              as expectation_method,
    round(f.duration_minutes - expected_duration_minutes, 1)  as delay_minutes,
    coalesce(f.duration_minutes - expected_duration_minutes > {{ var('delay_threshold_minutes') }}, false)
                                                              as is_delayed
from f
left join route_norms r using (departure_airport_key, arrival_airport_key)
