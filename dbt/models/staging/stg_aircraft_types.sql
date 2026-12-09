select aircraft_type_name, manufacturer, iata_type_code, icao_type_code
from {{ silver_source('aircraft_types') }}
