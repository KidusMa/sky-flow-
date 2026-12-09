select snapshot_ts, icao24, callsign,
       regexp_extract(callsign, '^([A-Z]{3})[0-9]', 1) as airline_icao,
       origin_country, latitude, longitude,
       coalesce(baro_altitude_m, geo_altitude_m) as altitude_m,
       velocity_ms, velocity_kmh, heading_deg, vertical_rate_ms, on_ground
from {{ silver_source('flight_states') }}
where icao24 is not null
qualify row_number() over (partition by icao24, snapshot_ts order by snapshot_ts) = 1
