"""OpenLineage: no-op when disabled, START/COMPLETE/FAIL events with parent facet when enabled."""

from __future__ import annotations

import json
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer

import pytest

pytest.importorskip("openlineage.client")
from skyflow.utils import lineage as ol  # noqa: E402


@pytest.fixture
def collector(monkeypatch):
    events: list[dict] = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):  # noqa: N802
            events.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(201)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    monkeypatch.setenv("OPENLINEAGE_URL", f"http://127.0.0.1:{server.server_port}")
    monkeypatch.setattr(ol, "_client", None)
    yield events
    server.shutdown()
    monkeypatch.setattr(ol, "_client", None)


def test_disabled_is_a_noop(monkeypatch):
    monkeypatch.delenv("OPENLINEAGE_URL", raising=False)
    with ol.lineage_run("job", [("file", "/a")], [("file", "/b")]) as run_id:
        assert run_id


def test_complete_run_with_datasets_and_parent(collector, monkeypatch, lake):
    monkeypatch.setenv("AIRFLOW_CTX_DAG_ID", "skyflow_05_silver_transform")
    monkeypatch.setenv("AIRFLOW_CTX_TASK_ID", "build")
    monkeypatch.setenv("AIRFLOW_CTX_DAG_RUN_ID", "manual__1")
    with ol.lineage_run(
        "transform.silver",
        [ol.lake_dataset(lake, "bronze", "flight")],
        [ol.lake_dataset(lake, "silver", "flights")],
    ):
        pass
    assert [e["eventType"] for e in collector] == ["START", "COMPLETE"]
    ev = collector[-1]
    assert ev["job"] == {"namespace": "skyflow", "name": "transform.silver", "facets": {}}
    assert ev["inputs"][0]["namespace"] == "file" and ev["inputs"][0]["name"].endswith("/bronze/flight")
    assert ev["run"]["facets"]["parent"]["job"]["name"] == "skyflow_05_silver_transform.build"


def test_failed_run_emits_fail_and_reraises(collector):
    with pytest.raises(ZeroDivisionError), ol.lineage_run("boom"):
        1 / 0  # noqa: B018
    assert [e["eventType"] for e in collector] == ["START", "FAIL"]


def test_dataset_naming():
    assert ol.http_dataset("https://opensky-network.org/api/states/all") == (
        "https://opensky-network.org",
        "/api/states/all",
    )
    assert ol.postgres_dataset("postgresql+psycopg2://u:p@db:5432/warehouse", "gold", "fact_flights") == (
        "postgres://db:5432",
        "warehouse.gold.fact_flights",
    )
