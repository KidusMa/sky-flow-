-- Point-in-time feature set for flight-delay prediction: one row per flight.
-- Every historical aggregate only looks at flights that departed between
-- `ml_history_days` and `ml_label_lag_hours` before this departure, so no feature
-- uses information that would not have been known when the flight left the gate.
{% set hist = "range between interval " ~ var('ml_history_days') ~ " days preceding and interval "
              ~ var('ml_label_lag_hours') ~ " hours preceding" %}

with base as (
    select
        f.flight_id,
        f.departure_ts,
        f.departure_airport_key,
        f.arrival_airport_key,
        f.airline_key,
        ac.icao_type_code,
        f.distance_km,
        f.is_domestic,
        t.hour_of_day,
        t.day_of_week,
        t.is_weekend,
        t.month,
        d.delay_minutes,
        d.is_delayed,
        f.duration_minutes,
        dw.temperature_c        as dep_temperature_c,
        dw.wind_speed_kt        as dep_wind_speed_kt,
        dw.wind_gust_kt         as dep_wind_gust_kt,
        dw.visibility_m         as dep_visibility_m,
        dw.precip_mm            as dep_precip_mm,
        dw.has_thunderstorm     as dep_thunderstorm,
        dw.is_snowing           as dep_snow,
        dw.flight_category      as dep_flight_category,
        aw.wind_speed_kt        as arr_wind_speed_kt,
        aw.visibility_m         as arr_visibility_m,
        aw.has_thunderstorm     as arr_thunderstorm,
        aw.flight_category      as arr_flight_category
    from {{ ref('fact_flights') }} f
    join {{ ref('fact_delay') }} d using (flight_id)
    join {{ ref('dim_time') }} t on t.time_key = f.time_key
    left join {{ ref('dim_aircraft') }} ac on ac.aircraft_key = f.aircraft_key
    left join {{ ref('fact_weather') }} dw on dw.weather_key = f.departure_weather_key
    left join {{ ref('fact_weather') }} aw on aw.weather_key = f.arrival_weather_key
    where f.departure_airport_key <> -1 and f.arrival_airport_key <> -1
      and d.delay_minutes is not null
)
select
    flight_id,
    departure_ts,
    -- labels
    delay_minutes                                           as label_delay_minutes,
    is_delayed                                              as label_is_delayed,
    -- identifiers usable as categorical features
    departure_airport_key, arrival_airport_key, airline_key,
    coalesce(icao_type_code, 'UNKN')                        as aircraft_type,
    -- calendar
    hour_of_day, day_of_week, is_weekend, month,
    -- route
    distance_km, is_domestic,
    -- congestion: scheduled departures from the same airport in the same hour
    count(*) over (partition by departure_airport_key, date_trunc('hour', departure_ts)) as dep_airport_hour_departures,
    count(*) over (partition by arrival_airport_key, date_trunc('hour', departure_ts))   as arr_airport_hour_departures,
    -- history (point in time)
    avg(case when is_delayed then 1.0 else 0.0 end) over (partition by departure_airport_key order by departure_ts {{ hist }}) as hist_dep_airport_delay_rate,
    avg(case when is_delayed then 1.0 else 0.0 end) over (partition by arrival_airport_key  order by departure_ts {{ hist }}) as hist_arr_airport_delay_rate,
    avg(case when is_delayed then 1.0 else 0.0 end) over (partition by airline_key          order by departure_ts {{ hist }}) as hist_airline_delay_rate,
    avg(delay_minutes)  over (partition by departure_airport_key, arrival_airport_key order by departure_ts {{ hist }}) as hist_route_avg_delay_minutes,
    avg(duration_minutes) over (partition by departure_airport_key, arrival_airport_key order by departure_ts {{ hist }}) as hist_route_avg_duration_minutes,
    count(*)            over (partition by departure_airport_key, arrival_airport_key order by departure_ts {{ hist }}) as hist_route_flights,
    -- weather at departure / arrival (latest METAR in the scheduled hour)
    dep_temperature_c, dep_wind_speed_kt, dep_wind_gust_kt, dep_visibility_m, dep_precip_mm,
    dep_thunderstorm, dep_snow, coalesce(dep_flight_category, 'UNKNOWN') as dep_flight_category,
    arr_wind_speed_kt, arr_visibility_m, arr_thunderstorm,
    coalesce(arr_flight_category, 'UNKNOWN')                as arr_flight_category
from base
