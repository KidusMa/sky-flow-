-- Guard against label leakage: recompute one history feature with an explicit self-join and make
-- sure it never counts flights that departed less than ml_label_lag_hours before the row.
with f as (select flight_id, departure_ts, departure_airport_key, arrival_airport_key, hist_route_flights
           from {{ ref('ml_delay_features') }}),
recount as (
    select a.flight_id, count(b.flight_id) as n
    from f a
    left join f b
      on b.departure_airport_key = a.departure_airport_key
     and b.arrival_airport_key = a.arrival_airport_key
     and b.departure_ts >= a.departure_ts - interval {{ var('ml_history_days') }} day
     and b.departure_ts <= a.departure_ts - interval {{ var('ml_label_lag_hours') }} hour
    group by 1
)
select f.flight_id, f.hist_route_flights, r.n
from f join recount r using (flight_id)
where f.hist_route_flights <> r.n
