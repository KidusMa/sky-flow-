with continents(continent_code, continent_name) as (
    values ('AF', 'Africa'), ('AN', 'Antarctica'), ('AS', 'Asia'), ('EU', 'Europe'),
           ('NA', 'North America'), ('OC', 'Oceania'), ('SA', 'South America')
)
select
    c.country_code                         as country_key,
    c.country_name,
    c.continent_code,
    coalesce(k.continent_name, 'Unknown')  as continent_name
from {{ ref('stg_countries') }} c
left join continents k using (continent_code)
union all
select 'XX', 'Unknown', null, 'Unknown'
