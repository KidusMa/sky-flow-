import json

import pytest
import responses
from skyflow.dashboard import metabase

MB = "http://mb.test"


def test_layout_wraps_on_24_column_grid():
    cards = [{"size": [12, 4]}, {"size": [12, 6]}, {"size": [16, 3]}, {"size": [8, 3]}, {"size": [6, 2]}]
    out = metabase.layout(cards, [1, 2, 3, 4, 5])
    assert [(c["row"], c["col"]) for c in out] == [(0, 0), (0, 12), (6, 0), (6, 16), (9, 0)]
    assert all(c["id"] < 0 for c in out)


def test_spec_is_complete():
    spec = metabase.load_spec()
    names = {d["name"] for d in spec["dashboards"]}
    assert {
        "Executive Dashboard",
        "Airport Analytics",
        "Airline Dashboard",
        "Aircraft Dashboard",
        "Geographic Dashboard",
        "Weather Dashboard",
    } <= names
    for d in spec["dashboards"]:
        for c in d["cards"]:
            assert c["sql"].strip() and "gold." in c["sql"], c["name"]
            assert sum(1 for _ in [c.get("size", [12, 6])]) and c.get("size", [12, 6])[0] <= 24


@pytest.fixture
def env(monkeypatch):
    monkeypatch.setenv("METABASE_URL", MB)
    monkeypatch.setenv("METABASE_ADMIN_EMAIL", "a@b.c")
    monkeypatch.setenv("METABASE_ADMIN_PASSWORD", "pw")
    monkeypatch.setenv("SKYFLOW_WAREHOUSE_URL", "postgresql+psycopg2://u:p@pg:5432/warehouse")


@responses.activate
def test_first_run_setup_creates_everything(env):
    responses.get(f"{MB}/api/session/properties", json={"has-user-setup": False, "setup-token": "tok"})
    responses.post(f"{MB}/api/setup", json={"id": "session-1"})
    responses.get(f"{MB}/api/database", json={"data": []})
    responses.post(f"{MB}/api/database", json={"id": 7})
    responses.post(f"{MB}/api/database/7/sync_schema", json={})
    responses.post(f"{MB}/api/database/7/rescan_values", json={})
    responses.get(f"{MB}/api/collection", json=[{"id": 1, "name": "Our analytics"}])
    responses.post(f"{MB}/api/collection", json={"id": 3})
    responses.get(f"{MB}/api/collection/3/items", json={"data": []})
    responses.post(f"{MB}/api/card", json={"id": 100})
    responses.post(f"{MB}/api/dashboard", json={"id": 50})
    responses.put(f"{MB}/api/dashboard/50", json={})
    spec = {
        "collection": "SkyFlow",
        "dashboards": [
            {
                "name": "D",
                "cards": [{"name": "c1", "sql": "select 1 from gold.x", "display": "scalar", "size": [6, 3]}],
            }
        ],
    }
    out = metabase.provision(spec=spec, wait=False)
    assert out == {"database_id": 7, "collection_id": 3, "dashboards": {"D": 50}}
    db_body = json.loads(
        next(
            c for c in responses.calls if c.request.url == f"{MB}/api/database" and c.request.method == "POST"
        ).request.body
    )
    assert db_body["details"]["host"] == "pg" and db_body["details"]["dbname"] == "warehouse"
    card_call = next(c for c in responses.calls if c.request.url.endswith("/api/card"))
    assert card_call.request.headers["X-Metabase-Session"] == "session-1"
    assert json.loads(card_call.request.body)["dataset_query"]["native"]["query"] == "select 1 from gold.x"


@responses.activate
def test_second_run_updates_in_place(env):
    responses.get(f"{MB}/api/session/properties", json={"has-user-setup": True})
    responses.post(f"{MB}/api/session", json={"id": "s2"})
    responses.get(f"{MB}/api/database", json={"data": [{"id": 7, "name": "SkyFlow Warehouse"}]})
    responses.post(f"{MB}/api/database/7/sync_schema", json={})
    responses.post(f"{MB}/api/database/7/rescan_values", json={})
    responses.get(f"{MB}/api/collection", json=[{"id": 3, "name": "SkyFlow"}])
    responses.get(
        f"{MB}/api/collection/3/items",
        match=[responses.matchers.query_param_matcher({"models": "card"})],
        json={"data": [{"id": 100, "name": "c1"}]},
    )
    responses.get(
        f"{MB}/api/collection/3/items",
        match=[responses.matchers.query_param_matcher({"models": "dashboard"})],
        json={"data": [{"id": 50, "name": "D"}]},
    )
    responses.put(f"{MB}/api/card/100", json={})
    responses.put(f"{MB}/api/dashboard/50", json={})
    spec = {"dashboards": [{"name": "D", "cards": [{"name": "c1", "sql": "select 2 from gold.x"}]}]}
    out = metabase.provision(spec=spec, wait=False)
    assert out["dashboards"] == {"D": 50}
    assert not any(
        c.request.method == "POST" and c.request.url.endswith(("/api/card", "/api/dashboard"))
        for c in responses.calls
    )


def test_missing_credentials_raise(monkeypatch):
    for k in ("METABASE_ADMIN_EMAIL", "METABASE_ADMIN_PASSWORD", "SKYFLOW_WAREHOUSE_URL"):
        monkeypatch.delenv(k, raising=False)
    with pytest.raises(RuntimeError, match="required"):
        metabase.provision(wait=False)
