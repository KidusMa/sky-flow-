-- State-vector snapshots: powers the live map, flight-density grid and altitude/speed analysis.
with airlines as (
    select icao_code, airline_key from {{ ref('dim_airline') }}
    where icao_code is not null
    qualify row_number() over (partition by icao_code order by is_active desc, airline_key) = 1
)
select
    s.icao24 || '-' || cast(epoch(s.snapshot_ts) as bigint)   as position_key,
    {{ time_key('s.snapshot_ts') }}                           as time_key,
    s.icao24                                                  as aircraft_key,
    coalesce(al.airline_key, -1)                              as airline_key,
    s.snapshot_ts,
    s.callsign,
    s.origin_country,
    s.latitude,
    s.longitude,
    floor(s.latitude)::integer                                as lat_cell,
    floor(s.longitude)::integer                               as lon_cell,
    s.altitude_m,
    s.velocity_kmh,
    s.heading_deg,
    s.vertical_rate_ms,
    s.on_ground
from {{ ref('stg_flight_states') }} s
left join airlines al on al.icao_code = s.airline_icao
