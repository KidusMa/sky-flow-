"""Provision Apache Superset from the same spec as Metabase (``dashboards/skyflow_dashboards.yaml``).

Every card becomes a Superset *virtual dataset* (its SQL) plus a chart; every dashboard is laid out
from the cards' sizes. Objects are matched by name, so re-running updates in place (idempotent).
The warehouse connection uses the read-only ``bi_reader`` role.

Card ``display`` → Superset viz type:
scalar→big_number_total, line→echarts_timeseries_line, bar→echarts_timeseries_bar,
row→echarts_timeseries_bar (horizontal), pie→pie, table→table, map pin→deck_scatter (OSM tiles),
map region→world_map (ISO-2 country codes).
"""

from __future__ import annotations

import json
import os
import time
import uuid
from typing import Any

import requests
from skyflow.dashboard.metabase import load_spec
from skyflow.utils.logging import get_logger

log = get_logger(__name__)
DATABASE_NAME = "SkyFlow Warehouse"
OSM_TILES = "tile://https://tile.openstreetmap.org/{z}/{x}/{y}.png"


class SupersetClient:
    def __init__(self, url: str, session: requests.Session | None = None, timeout: float = 60):
        self.url = url.rstrip("/")
        self.http = session or requests.Session()
        self.timeout = timeout

    def call(self, method: str, path: str, **kw: Any) -> Any:
        resp = self.http.request(method, f"{self.url}/api/v1{path}", timeout=self.timeout, **kw)
        if resp.status_code >= 400:
            raise RuntimeError(f"Superset {method} {path} -> {resp.status_code}: {resp.text[:300]}")
        return resp.json() if resp.content else None

    def wait_until_ready(self, attempts: int = 60, delay: float = 5.0) -> None:
        for _ in range(attempts):
            try:
                if self.http.get(f"{self.url}/health", timeout=10).status_code == 200:
                    return
            except requests.RequestException:
                pass
            time.sleep(delay)
        raise RuntimeError(f"Superset at {self.url} did not become healthy")

    def login(self, username: str, password: str) -> None:
        token = self.call(
            "POST",
            "/security/login",
            json={"username": username, "password": password, "provider": "db", "refresh": True},
        )
        self.http.headers["Authorization"] = f"Bearer {token['access_token']}"
        csrf = self.call("GET", "/security/csrf_token/")["result"]
        self.http.headers.update({"X-CSRFToken": csrf, "Referer": self.url})

    def find(self, resource: str, field: str, value: str, extra: dict | None = None) -> dict | None:
        """First object of ``resource`` whose ``field`` equals ``value`` (and matches ``extra``)."""
        filters = [{"col": field, "opr": "eq", "value": value}]
        q = json.dumps({"filters": filters, "page_size": 100})
        for obj in self.call("GET", f"/{resource}/", params={"q": _rison(q)}).get("result", []):
            if obj.get(field) == value and all(_get(obj, k) == v for k, v in (extra or {}).items()):
                return obj
        return None

    def upsert(self, resource: str, field: str, payload: dict, extra: dict | None = None) -> int:
        existing = self.find(resource, field, payload[field], extra)
        if existing:
            update = dict(payload)
            if resource == "dataset":  # PUT names the FK database_id, POST names it database
                update["database_id"] = update.pop("database")
            self.call("PUT", f"/{resource}/{existing['id']}", json=update)
            return int(existing["id"])
        return int(self.call("POST", f"/{resource}/", json=payload)["id"])


def _get(obj: dict, dotted: str) -> Any:
    for part in dotted.split("."):
        obj = obj.get(part) if isinstance(obj, dict) else None
    return obj


def _rison(json_text: str) -> str:
    """Minimal JSON→rison for flat filter objects (what Superset's list endpoints expect)."""
    obj = json.loads(json_text)

    def enc(v: Any) -> str:
        if isinstance(v, dict):
            return "(" + ",".join(f"{k}:{enc(x)}" for k, x in v.items()) + ")"
        if isinstance(v, list):
            return "!(" + ",".join(enc(x) for x in v) + ")"
        if isinstance(v, bool):
            return "!t" if v else "!f"
        if isinstance(v, int | float):
            return str(v)
        s = str(v).replace("!", "!!").replace("'", "!'")
        return f"'{s}'"

    return enc(obj)


# ------------------------------------------------------------------ chart params from the spec
def _metric(column: str, agg: str = "MAX") -> dict:
    return {"expressionType": "SQL", "sqlExpression": f"{agg}({column})", "label": column}


def chart_params(card: dict, columns: list[str]) -> tuple[str, dict]:
    """(viz_type, form_data) for one spec card given the dataset's column names."""
    viz = card.get("viz", {})
    display = card["display"]
    dims = viz.get("graph.dimensions", [])
    metrics = viz.get("graph.metrics", [])
    base = {"row_limit": 10000, "adhoc_filters": []}
    if display == "scalar":
        return "big_number_total", {**base, "metric": _metric(columns[0]), "header_font_size": 0.4}
    if display in ("bar", "row", "line"):
        params = {
            **base,
            "x_axis": dims[0],
            "metrics": [_metric(m) for m in metrics],
            "groupby": [],
            "x_axis_sort_asc": True,
            "show_legend": len(metrics) > 1,
        }
        if display == "line":
            if "date" in dims[0] or "time" in dims[0]:
                params["time_grain_sqla"] = "P1D"
            return "echarts_timeseries_line", params
        params["orientation"] = "horizontal" if display == "row" else "vertical"
        # keep the SQL's own ordering (top-N lists): sort by the first metric
        params["x_axis_sort"] = metrics[0] if metrics else None
        params["x_axis_sort_asc"] = display == "row"
        return "echarts_timeseries_bar", params
    if display == "pie":
        return "pie", {
            **base,
            "groupby": [viz["pie.dimension"]],
            "metric": _metric(viz["pie.metric"], "SUM"),
            "show_labels": True,
            "label_type": "key_percent",
        }
    if display == "map" and viz.get("map.type") == "pin":
        size = next(
            (
                c
                for c in columns
                if c not in (viz["map.latitude_column"], viz["map.longitude_column"])
                and c not in ("airport_code", "airport_name")
            ),
            None,
        )
        return "deck_scatter", {
            **base,
            "spatial": {
                "type": "latlong",
                "latCol": viz["map.latitude_column"],
                "lonCol": viz["map.longitude_column"],
            },
            "mapbox_style": OSM_TILES,
            "point_radius_fixed": {"type": "metric", "value": _metric(size, "SUM")}
            if size
            else {"type": "fix", "value": 1000},
            "point_unit": "square_m",
            "min_radius": 2,
            "max_radius": 30,
            "multiplier": 10,
            "color_picker": {"r": 0, "g": 122, "b": 135, "a": 0.8},
            "viewport": {"longitude": 0, "latitude": 25, "zoom": 1.2, "bearing": 0, "pitch": 0},
        }
    if display == "map":
        return "world_map", {
            **base,
            "entity": viz["map.dimension"],
            "country_fieldtype": "cca2",
            "metric": _metric(viz["map.metric"], "SUM"),
            "show_bubbles": False,
        }
    return "table", {**base, "query_mode": "raw", "all_columns": columns, "order_by_cols": []}


def query_context(ds_id: int, viz_type: str, params: dict) -> dict:
    """The saved query a chart needs for the chart-data API, reports and cache warm-up.

    The dashboards themselves build queries from ``params`` in the browser; this mirrors them.
    """
    if viz_type == "big_number_total":
        columns, metrics = [], [params["metric"]]
    elif viz_type.startswith("echarts_timeseries"):
        columns, metrics = [params["x_axis"]], params["metrics"]
    elif viz_type == "pie":
        columns, metrics = params["groupby"], [params["metric"]]
    elif viz_type == "world_map":
        columns, metrics = [params["entity"]], [params["metric"]]
    elif viz_type == "deck_scatter":
        sp = params["spatial"]
        columns = [sp["latCol"], sp["lonCol"]]
        size = params["point_radius_fixed"]
        metrics = [size["value"]] if size["type"] == "metric" else []
    else:
        columns, metrics = params["all_columns"], []
    query = {
        "columns": columns,
        "metrics": metrics,
        "filters": [],
        "row_limit": params["row_limit"],
        "orderby": [[metrics[0], False]] if metrics and viz_type != "big_number_total" else [],
    }
    return {
        "datasource": {"id": ds_id, "type": "table"},
        "force": False,
        "queries": [query],
        "form_data": params,
        "result_format": "json",
        "result_type": "full",
    }


def _layout(chart_ids: list[tuple[int, list[int], str]]) -> dict:
    """position_json: rows filled left-to-right; Metabase 24-col widths map to Superset's 12."""
    pos: dict[str, Any] = {
        "DASHBOARD_VERSION_KEY": "v2",
        "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
        "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
    }
    row_id, used = None, 12
    for chart_id, (w, h), name in chart_ids:
        width = max(1, min(12, round(w / 2)))
        if row_id is None or used + width > 12:
            row_id, used = f"ROW-{uuid.uuid4().hex[:10]}", 0
            pos[row_id] = {
                "type": "ROW",
                "id": row_id,
                "children": [],
                "parents": ["ROOT_ID", "GRID_ID"],
                "meta": {"background": "BACKGROUND_TRANSPARENT"},
            }
            pos["GRID_ID"]["children"].append(row_id)
        cid = f"CHART-{chart_id}"
        pos[cid] = {
            "type": "CHART",
            "id": cid,
            "children": [],
            "parents": ["ROOT_ID", "GRID_ID", row_id],
            "meta": {"chartId": chart_id, "width": width, "height": h * 10, "sliceName": name},
        }
        pos[row_id]["children"].append(cid)
        used += width
    return pos


def provision(client: SupersetClient, warehouse_uri: str, spec: dict | None = None) -> dict[str, Any]:
    spec = spec or load_spec()
    db_id = client.upsert(
        "database",
        "database_name",
        {
            "database_name": DATABASE_NAME,
            "sqlalchemy_uri": warehouse_uri,
            "expose_in_sqllab": True,
            "allow_dml": False,
        },
    )
    report: dict[str, Any] = {"database_id": db_id, "dashboards": {}}
    for dash in spec["dashboards"]:
        slug = "skyflow-" + "-".join(dash["name"].lower().split())
        dash_id = client.upsert(
            "dashboard",
            "dashboard_title",
            {
                "dashboard_title": dash["name"],
                "slug": slug,
                "published": True,
            },
        )
        placed = []
        for card in dash["cards"]:
            table_name = f"sf_{slug[8:]}__{card['name']}".lower()
            table_name = "".join(ch if ch.isalnum() else "_" for ch in table_name)[:250]
            sql = card["sql"].strip().rstrip(";")
            ds_id = client.upsert(
                "dataset",
                "table_name",
                {"database": db_id, "schema": "gold", "table_name": table_name, "sql": sql},
                extra={"database.id": db_id},
            )
            client.call("PUT", f"/dataset/{ds_id}/refresh")  # discover the SQL's output columns
            columns = [c["column_name"] for c in client.call("GET", f"/dataset/{ds_id}")["result"]["columns"]]
            viz_type, params = chart_params(card, columns)
            params.update({"datasource": f"{ds_id}__table", "viz_type": viz_type})
            chart_id = client.upsert(
                "chart",
                "slice_name",
                {
                    "slice_name": card["name"],
                    "viz_type": viz_type,
                    "datasource_id": ds_id,
                    "datasource_type": "table",
                    "params": json.dumps(params),
                    "dashboards": [dash_id],
                    "query_context": json.dumps(query_context(ds_id, viz_type, params)),
                },
            )
            placed.append((chart_id, card.get("size", [12, 6]), card["name"]))
        client.call(
            "PUT",
            f"/dashboard/{dash_id}",
            json={
                "position_json": json.dumps(_layout(placed)),
                "json_metadata": json.dumps({"color_scheme": "supersetColors", "refresh_frequency": 0}),
            },
        )
        report["dashboards"][dash["name"]] = {
            "id": dash_id,
            "charts": len(placed),
            "url": f"{client.url}/superset/dashboard/{slug}/",
        }
    return report


def provision_from_env() -> dict[str, Any]:
    client = SupersetClient(os.environ.get("SUPERSET_URL", "http://localhost:8088"))
    client.wait_until_ready()
    client.login(os.environ.get("SUPERSET_ADMIN_USER", "admin"), os.environ["SUPERSET_ADMIN_PASSWORD"])
    uri = os.environ["SUPERSET_WAREHOUSE_URL"].replace("postgresql+psycopg2://", "postgresql://")
    report = provision(client, uri)
    log.info("Superset provisioned: %s", {k: v["charts"] for k, v in report["dashboards"].items()})
    return report
