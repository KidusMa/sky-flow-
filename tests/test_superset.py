"""Superset provisioning against a stateful fake REST API (no running Superset needed)."""

from __future__ import annotations

import json
import re

import responses
from skyflow.dashboard import superset as ss
from skyflow.dashboard.metabase import load_spec

URL = "http://superset.test"


class FakeSuperset:
    """Just enough of /api/v1 for provisioning: login, csrf, list/create/update, dataset refresh."""

    def __init__(self):
        self.objects: dict[str, dict[int, dict]] = {
            "database": {},
            "dashboard": {},
            "dataset": {},
            "chart": {},
        }
        self.next_id = 1
        self.puts = 0

    def register(self, rsps):
        rsps.add(responses.POST, f"{URL}/api/v1/security/login", json={"access_token": "jwt"})
        rsps.add(responses.GET, f"{URL}/api/v1/security/csrf_token/", json={"result": "csrf"})
        for res in self.objects:
            rsps.add_callback(responses.GET, re.compile(rf"{URL}/api/v1/{res}/\?q=.*"), self._list(res))
            rsps.add_callback(responses.POST, f"{URL}/api/v1/{res}/", self._create(res))
            rsps.add_callback(responses.PUT, re.compile(rf"{URL}/api/v1/{res}/\d+$"), self._update(res))
        rsps.add_callback(
            responses.PUT, re.compile(rf"{URL}/api/v1/dataset/\d+/refresh"), lambda r: (200, {}, "{}")
        )
        rsps.add_callback(responses.GET, re.compile(rf"{URL}/api/v1/dataset/\d+$"), self._get_dataset)

    def _list(self, res):
        def cb(_req):
            result = []
            for oid, obj in self.objects[res].items():
                item = {"id": oid, **obj}
                if res == "dataset":
                    item["database"] = {"id": obj["database"]}
                result.append(item)
            return 200, {}, json.dumps({"result": result, "count": len(result)})

        return cb

    def _create(self, res):
        def cb(req):
            body = json.loads(req.body)
            assert req.headers["X-CSRFToken"] == "csrf" and req.headers["Authorization"] == "Bearer jwt"
            oid, self.next_id = self.next_id, self.next_id + 1
            self.objects[res][oid] = body
            return 201, {}, json.dumps({"id": oid, "result": body})

        return cb

    def _update(self, res):
        def cb(req):
            oid = int(req.url.rsplit("/", 1)[1])
            body = json.loads(req.body)
            if res == "dataset":
                assert "database" not in body, "PUT /dataset must use database_id"
                body["database"] = body.pop("database_id")
            self.objects[res][oid].update(body)
            self.puts += 1
            return 200, {}, json.dumps({"id": oid})

        return cb

    def _get_dataset(self, req):
        oid = int(req.url.rsplit("/", 1)[1])
        sql = self.objects["dataset"][oid]["sql"]
        select = re.search(r"select\s+(.*?)\s+from", sql, re.S | re.I).group(1)
        cols = [re.split(r"\s+as\s+|\.", c.strip(), flags=re.I)[-1].strip() for c in select.split(",")]
        return 200, {}, json.dumps({"result": {"columns": [{"column_name": c} for c in cols]}})


@responses.activate
def test_provision_creates_everything_once_and_is_idempotent():
    fake = FakeSuperset()
    fake.register(responses)
    client = ss.SupersetClient(URL)
    client.login("admin", "pw")
    spec = load_spec()
    n_cards = sum(len(d["cards"]) for d in spec["dashboards"])

    report = ss.provision(client, "postgresql://bi_reader:x@db/warehouse", spec)
    assert len(fake.objects["chart"]) == len(fake.objects["dataset"]) == n_cards
    assert len(fake.objects["dashboard"]) == len(spec["dashboards"]) == len(report["dashboards"])
    viz = {c["slice_name"]: c["viz_type"] for c in fake.objects["chart"].values()}
    assert viz["Total Flights"] == "big_number_total"
    assert viz["Airport Map"] == "deck_scatter"
    assert viz["Departures by Country"] == "world_map"
    for chart in fake.objects["chart"].values():
        qc = json.loads(chart["query_context"])
        assert qc["datasource"]["id"] == chart["datasource_id"] and qc["queries"]
    exec_dash = next(
        d for d in fake.objects["dashboard"].values() if d["dashboard_title"] == "Executive Dashboard"
    )
    layout = json.loads(exec_dash["position_json"])
    assert sum(1 for v in layout.values() if isinstance(v, dict) and v.get("type") == "CHART") == 7

    ss.provision(client, "postgresql://bi_reader:x@db/warehouse", spec)  # second run: updates only
    assert len(fake.objects["chart"]) == n_cards and len(fake.objects["dataset"]) == n_cards


def test_chart_params_mapping():
    viz, params = ss.chart_params(
        {"display": "row", "viz": {"graph.dimensions": ["airline"], "graph.metrics": ["flights"]}},
        ["airline", "flights"],
    )
    assert viz == "echarts_timeseries_bar" and params["orientation"] == "horizontal"
    viz, params = ss.chart_params(
        {"display": "line", "viz": {"graph.dimensions": ["date_day"], "graph.metrics": ["flights"]}},
        ["date_day", "flights"],
    )
    assert params["time_grain_sqla"] == "P1D"
    viz, params = ss.chart_params({"display": "table"}, ["a", "b"])
    assert viz == "table" and params["all_columns"] == ["a", "b"]


def test_layout_wraps_rows_at_twelve_columns():
    layout = ss._layout([(1, [16, 6], "a"), (2, [8, 6], "b"), (3, [24, 4], "c")])
    rows = [v for v in layout.values() if isinstance(v, dict) and v.get("type") == "ROW"]
    assert [len(r["children"]) for r in rows] == [2, 1]
