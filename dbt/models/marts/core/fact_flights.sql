with flights as (
    select * from {{ ref('stg_flights') }}
),
airport_by_code as (
    select * from {{ ref('int_airport_codes') }}
),
airlines as (
    select icao_code, airline_key from {{ ref('dim_airline') }}
    where icao_code is not null
    qualify row_number() over (partition by icao_code order by is_active desc, airline_key) = 1
),
positions as (  -- observed performance from state vectors captured while the flight was airborne
    select f.flight_id,
           avg(s.velocity_kmh)  filter (where not s.on_ground) as observed_avg_speed_kmh,
           max(s.altitude_m)    filter (where not s.on_ground) as observed_max_altitude_m,
           count(*)                                           as position_reports
    from flights f
    join {{ ref('stg_flight_states') }} s
      on s.icao24 = f.icao24 and s.snapshot_ts between f.departure_ts and f.arrival_ts
    group by 1
)
select
    f.flight_id,
    {{ time_key('f.departure_ts') }}                         as time_key,
    {{ time_key('f.arrival_ts') }}                           as arrival_time_key,
    coalesce(dep.airport_key, -1)                            as departure_airport_key,
    coalesce(arr.airport_key, -1)                            as arrival_airport_key,
    coalesce(al.airline_key, -1)                             as airline_key,
    coalesce(f.icao24, '-1')                                 as aircraft_key,
    case when dep.airport_key is not null
         then f.departure_airport_icao || '-' || cast({{ time_key('f.departure_ts') }} as varchar) end
                                                             as departure_weather_key,
    case when arr.airport_key is not null
         then f.arrival_airport_icao || '-' || cast({{ time_key('f.arrival_ts') }} as varchar) end
                                                             as arrival_weather_key,
    f.callsign,
    f.departure_airport_icao,
    f.arrival_airport_icao,
    f.departure_ts,
    f.arrival_ts,
    f.duration_minutes,
    round({{ haversine_km('dep.latitude', 'dep.longitude', 'arr.latitude', 'arr.longitude') }}, 1) as distance_km,
    round({{ haversine_km('dep.latitude', 'dep.longitude', 'arr.latitude', 'arr.longitude') }}
          / nullif(f.duration_minutes / 60.0, 0), 1)       as block_speed_kmh,
    round(p.observed_avg_speed_kmh, 1)                       as observed_avg_speed_kmh,
    round(p.observed_max_altitude_m, 0)                      as observed_max_altitude_m,
    coalesce(p.position_reports, 0)                          as position_reports,
    dep.country_key                                          as departure_country_key,
    arr.country_key                                          as arrival_country_key,
    case when dep.country_key is null or arr.country_key is null then null
         else dep.country_key = arr.country_key end          as is_domestic
from flights f
left join airport_by_code dep on dep.code = f.departure_airport_icao
left join airport_by_code arr on arr.code = f.arrival_airport_icao
left join airlines al on al.icao_code = f.airline_icao
left join positions p using (flight_id)
