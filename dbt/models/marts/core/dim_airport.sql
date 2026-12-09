select
    a.airport_id                 as airport_key,
    a.airport_code,
    a.ident,
    a.icao_code,
    a.iata_code,
    a.airport_name,
    a.airport_type,
    a.municipality,
    a.region_code,
    coalesce(a.country_code, 'XX') as country_key,
    a.continent_code,
    a.latitude,
    a.longitude,
    a.elevation_m,
    a.has_scheduled_service
from {{ ref('stg_airports') }} a
union all
select -1, '-1', '-1', null, null, 'Unknown airport', 'unknown', null, null, 'XX', null,
       null, null, null, false
