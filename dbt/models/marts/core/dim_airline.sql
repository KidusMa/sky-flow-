select
    a.airline_id            as airline_key,
    a.airline_name,
    a.iata_code,
    a.icao_code,
    a.callsign,
    a.alias,
    a.country_name,
    coalesce(c.country_key, 'XX') as country_key,
    a.is_active
from {{ ref('stg_airlines') }} a
left join {{ ref('dim_country') }} c on lower(c.country_name) = lower(a.country_name)
union all
select -1, 'Unknown airline', null, null, null, null, null, 'XX', false
