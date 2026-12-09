select route_id, airline_code, cast(airline_id as integer) as airline_id,
       source_airport_code, destination_airport_code, is_codeshare, cast(stops as integer) as stops, equipment
from {{ silver_source('routes') }}
