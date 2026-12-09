{{ config(materialized='ephemeral') }}
-- Lookup from any ICAO-style code (icao_code or ident) to exactly one airport.
-- When a code is shared, the busier airport type wins.
with candidates as (
    select icao_code as code, airport_key, latitude, longitude, country_key, airport_type, 1 as pref
    from {{ ref('dim_airport') }} where icao_code is not null and airport_key <> -1
    union all
    select ident, airport_key, latitude, longitude, country_key, airport_type, 2
    from {{ ref('dim_airport') }} where airport_key <> -1
)
select code, airport_key, latitude, longitude, country_key
from candidates
qualify row_number() over (
    partition by code
    order by pref,
             case airport_type when 'large_airport' then 0 when 'medium_airport' then 1 else 2 end,
             airport_key) = 1
