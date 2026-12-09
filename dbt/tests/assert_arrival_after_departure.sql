select flight_id from {{ ref('fact_flights') }} where arrival_ts <= departure_ts
