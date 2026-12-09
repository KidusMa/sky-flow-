-- One row per airframe (ICAO 24-bit address) seen in flights/states or listed in the registry.
with seen as (
    select icao24 from {{ ref('stg_flights') }}
    union
    select icao24 from {{ ref('stg_flight_states') }}
    union
    select icao24 from {{ ref('stg_aircraft_registry') }}
),
types as (
    select icao_type_code, min(aircraft_type_name) as aircraft_type_name, min(manufacturer) as manufacturer
    from {{ ref('stg_aircraft_types') }}
    where icao_type_code is not null
    group by 1
)
select
    s.icao24                                                     as aircraft_key,
    r.registration,
    coalesce(r.icao_type_code, 'UNKN')                           as icao_type_code,
    coalesce(t.aircraft_type_name, r.model, 'Unknown model')     as aircraft_model,
    coalesce(r.manufacturer, t.manufacturer, 'Unknown')          as manufacturer,
    r.operator,
    r.operator_icao
from seen s
left join {{ ref('stg_aircraft_registry') }} r using (icao24)
left join types t on t.icao_type_code = r.icao_type_code
union all
select '-1', null, 'UNKN', 'Unknown model', 'Unknown', null, null
