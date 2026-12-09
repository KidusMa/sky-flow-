-- 1x1 degree grid of aircraft positions for the geographic heat map.
select lat_cell, lon_cell, lat_cell + 0.5 as latitude, lon_cell + 0.5 as longitude,
       count(*) as position_reports, count(distinct aircraft_key) as aircraft,
       round(avg(altitude_m), 0) as avg_altitude_m
from {{ ref('fact_flight_positions') }}
where not on_ground
group by 1, 2
