-- Hour grain. Covers every hour that appears in any event table (or today, when empty).
with bounds as (
    select
        coalesce(min(d), current_date)::timestamp                         as start_ts,
        (coalesce(max(d), current_date) + interval 1 day)::timestamp      as end_ts
    from (
        select cast(departure_ts as date) as d from {{ ref('stg_flights') }}
        union all select cast(arrival_ts as date) from {{ ref('stg_flights') }}
        union all select cast(snapshot_ts as date) from {{ ref('stg_flight_states') }}
        union all select cast(observed_at as date) from {{ ref('stg_weather') }}
    )
),
hours as (
    select unnest(range(start_ts, end_ts, interval 1 hour)) as ts_hour from bounds
)
select
    {{ time_key('ts_hour') }}                       as time_key,
    ts_hour,
    cast(ts_hour as date)                           as date_day,
    year(ts_hour)                                   as year,
    quarter(ts_hour)                                as quarter,
    month(ts_hour)                                  as month,
    monthname(ts_hour)                              as month_name,
    day(ts_hour)                                    as day_of_month,
    isodow(ts_hour)                                 as day_of_week,
    dayname(ts_hour)                                as day_name,
    hour(ts_hour)                                   as hour_of_day,
    isodow(ts_hour) in (6, 7)                       as is_weekend,
    case when hour(ts_hour) < 6 then 'Night'
         when hour(ts_hour) < 12 then 'Morning'
         when hour(ts_hour) < 18 then 'Afternoon'
         else 'Evening' end                         as part_of_day
from hours
