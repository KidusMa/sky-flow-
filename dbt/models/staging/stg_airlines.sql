select cast(airline_id as integer) as airline_id, airline_name, alias, iata_code, icao_code, callsign,
       country_name, is_active
from {{ silver_source('airlines') }}
