-- How does weather affect flight operations? Departure weather vs delay and volume.
select w.weather_condition, w.wind_band, w.visibility_band, w.flight_category,
       count(*)                                                       as departures,
       round(avg(d.delay_minutes), 1)                                 as avg_delay_minutes,
       round(100.0 * avg(case when d.is_delayed then 1 else 0 end), 1) as pct_delayed,
       round(avg(w.temperature_c), 1)                                 as avg_temperature_c,
       round(avg(w.wind_speed_kt), 1)                                 as avg_wind_kt,
       round(avg(w.visibility_m), 0)                                  as avg_visibility_m
from {{ ref('fact_delay') }} d
join {{ ref('fact_weather') }} w on w.weather_key = d.departure_weather_key
group by 1, 2, 3, 4
