select
    cast(airport_id as integer)            as airport_id,
    airport_code, ident, icao_code, iata_code, name as airport_name, airport_type,
    latitude, longitude, elevation_ft, elevation_m,
    continent_code, country_code, region_code, municipality, has_scheduled_service
from {{ silver_source('airports') }}
