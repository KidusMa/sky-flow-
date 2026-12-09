# Apache Superset next to Metabase

```bash
make superset        # builds the image, starts Superset, provisions the dashboards
# or
docker compose --profile superset up -d --build superset
docker compose --profile superset run --rm superset-provision
```

Superset: <http://localhost:8088> (admin / `SUPERSET_ADMIN_PASSWORD`, default `admin`).

Both tools are provisioned from **the same file**, `dashboards/skyflow_dashboards.yaml`, so they
always show the same pages and numbers. Both read the warehouse through the read-only `bi_reader`
role.

`skyflow superset` (`src/dashboard/superset.py`) uses Superset's REST API:

1. logs in (JWT), fetches a CSRF token
2. creates or updates the **SkyFlow Warehouse** database connection (DML disabled)
3. for every card: a *virtual dataset* holding the card's SQL, then a chart with a saved query
   context (so the chart-data API, reports and cache warm-up work)
4. for every dashboard: a 12-column layout built from the card sizes

Every object is matched by name, so re-running updates in place. Verified against Superset 6.1.0:
7 dashboards and 26 charts, every chart returns data, and a second run creates no duplicates.

| Card `display` | Superset chart |
|---|---|
| scalar | Big Number |
| line / bar / row | ECharts time-series line / bar (row = horizontal bar) |
| pie | Pie |
| table | Table (raw records) |
| map (pin) | deck.gl Scatterplot on OpenStreetMap tiles (no Mapbox key needed) |
| map (region) | World Map (ISO-2 country codes) |

![Superset airport analytics](screenshots/superset/airport_analytics.png)

## Metabase or Superset?

| | Metabase | Superset |
|---|---|---|
| Best for | business users, self-service questions | analysts and engineers, SQL-heavy exploration |
| Learning curve | very low | moderate |
| Chart types | ~20, sensible defaults | 40+ incl. deck.gl geospatial, ECharts |
| SQL editor | good | SQL Lab: multiple tabs, query history, CTAS |
| Semantic layer | models + metrics | datasets with metrics and calculated columns |
| Access control | collections, data sandboxing (paid) | fine-grained RBAC and row-level security (free) |
| Embedding | static embedding free, interactive paid | free (guest tokens) |
| Caching | per question | Redis/memcached, per chart and dataset |
| Footprint | one JVM container (~1 GB RAM) | Python web app (plus Redis/Celery for async queries at scale) |
| In SkyFlow | default (DAG 7 provisions it) | optional `superset` profile, same spec |

**Recommendation:** keep Metabase as the default for its simple self-service. Add Superset when
you need large geospatial views (the flight-density grid has thousands of cells), row-level
security for external users, or SQL Lab for analysts.
