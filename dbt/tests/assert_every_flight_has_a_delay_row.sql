select f.flight_id
from {{ ref('fact_flights') }} f
left join {{ ref('fact_delay') }} d using (flight_id)
where d.flight_id is null
