# Dashboards

Metabase dashboards are defined as code in `dashboards/skyflow_dashboards.yaml` and provisioned by
DAG 7 (`skyflow dashboards`). Every card is native SQL over the PostgreSQL `gold` schema.

> Screenshots below come from a full Docker run on **synthetic demo flights** (real airports,
> airlines and routes), because the sandbox that produced them could not reach OpenSky or NOAA.
> Map backgrounds are missing for the same reason (no access to the tile server).

| Page | Answers |
|---|---|
| Executive | total flights, active aircraft, airlines, airports, countries, % delayed |
| Airport Analytics | top airports, arrivals vs departures, airport map, highest delays |
| Airline | flights per airline, published routes, fleet size and utilisation |
| Aircraft | most common models, flight hours, average speed, altitude distribution |
| Geographic | departures by country (choropleth), country table, flight density grid |
| Weather | delay by condition, wind vs delay, temperature vs flights, visibility |
| Busiest Hours | average departures per UTC hour |

## Executive
![Executive](screenshots/executive_dashboard.png)

## Airport analytics
![Airports](screenshots/airport_analytics.png)

## Airlines
![Airlines](screenshots/airline_dashboard.png)

## Aircraft
![Aircraft](screenshots/aircraft_dashboard.png)

## Geographic
![Geographic](screenshots/geographic_dashboard.png)

## Weather
![Weather](screenshots/weather_dashboard.png)

## Busiest hours
![Busiest hours](screenshots/busiest_hours.png)
