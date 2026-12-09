select station_icao, observed_at, temperature_c, dewpoint_c, wind_direction_deg, wind_variable,
       wind_speed_kt, wind_speed_ms, wind_gust_kt, visibility_sm, visibility_m, pressure_hpa, precip_mm,
       is_raining, is_snowing, has_thunderstorm, has_fog, flight_category, weather_string
from {{ silver_source('weather') }}
where station_icao is not null and observed_at is not null
qualify row_number() over (partition by station_icao, observed_at order by observed_at) = 1
