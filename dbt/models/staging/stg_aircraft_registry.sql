select icao24, registration, icao_type_code, manufacturer, model, operator, operator_icao
from {{ silver_source('aircraft_registry') }}
qualify row_number() over (partition by icao24 order by registration nulls last) = 1
