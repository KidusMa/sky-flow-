-- Airport x hour weather (latest METAR in the hour). Doubles as the weather dimension for flights.
with ranked as (
    select w.*, {{ time_key('observed_at') }} as time_key,
           row_number() over (partition by station_icao, date_trunc('hour', observed_at)
                              order by observed_at desc) as rn
    from {{ ref('stg_weather') }} w
)
select
    r.station_icao || '-' || cast(r.time_key as varchar)  as weather_key,
    coalesce(a.airport_key, -1)                           as airport_key,
    r.time_key,
    r.station_icao,
    r.observed_at,
    r.temperature_c,
    r.dewpoint_c,
    r.wind_direction_deg,
    r.wind_speed_kt,
    r.wind_speed_ms,
    r.wind_gust_kt,
    r.visibility_m,
    r.pressure_hpa,
    r.precip_mm,
    r.is_raining,
    r.is_snowing,
    r.has_thunderstorm,
    r.has_fog,
    r.flight_category,
    case when r.has_thunderstorm then 'Thunderstorm'
         when r.is_snowing then 'Snow'
         when r.is_raining then 'Rain'
         when r.has_fog then 'Fog/Mist'
         else 'No precipitation' end                      as weather_condition,
    case when r.wind_speed_kt is null then null
         when r.wind_speed_kt < 10 then '0-9 kt'
         when r.wind_speed_kt < 20 then '10-19 kt'
         when r.wind_speed_kt < 30 then '20-29 kt'
         else '30+ kt' end                                as wind_band,
    case when r.visibility_m is null then null
         when r.visibility_m < 1600 then '< 1 mi'
         when r.visibility_m < 4800 then '1-3 mi'
         when r.visibility_m < 8000 then '3-5 mi'
         else '5+ mi' end                                 as visibility_band
from ranked r
left join {{ ref('int_airport_codes') }} a on a.code = r.station_icao
where r.rn = 1
