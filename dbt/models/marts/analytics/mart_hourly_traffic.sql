-- What are the busiest hours of the day (UTC)?
select t.hour_of_day, t.part_of_day,
       count(*)                                     as departures,
       count(distinct t.date_day)                   as days_observed,
       round(count(*) * 1.0 / count(distinct t.date_day), 1) as avg_departures_per_day,
       round(avg(d.delay_minutes), 1)               as avg_delay_minutes
from {{ ref('fact_flights') }} f
join {{ ref('dim_time') }} t using (time_key)
left join {{ ref('fact_delay') }} d using (flight_id)
group by 1, 2
