"""Provision Metabase from code: first-run setup, warehouse connection, collection, cards, dashboards.

Everything is idempotent (matched by name), so DAG 7 can run it daily: it re-syncs the warehouse
schema, refreshes field values and updates cards whose SQL changed in ``dashboards/*.yaml``.
"""

from __future__ import annotations

import os
import time
from typing import Any
from urllib.parse import urlparse

import requests
import yaml
from skyflow.utils.config import load_settings, resolve_path
from skyflow.utils.logging import get_logger

log = get_logger(__name__)
SPEC_FILE = "dashboards/skyflow_dashboards.yaml"
GRID_WIDTH = 24


class MetabaseClient:
    def __init__(self, url: str, session: requests.Session | None = None, timeout: float = 60):
        self.url = url.rstrip("/")
        self.http = session or requests.Session()
        self.timeout = timeout

    def call(self, method: str, path: str, **kw: Any) -> Any:
        resp = self.http.request(method, f"{self.url}/api{path}", timeout=self.timeout, **kw)
        if resp.status_code >= 400:
            raise RuntimeError(f"Metabase {method} {path} -> {resp.status_code}: {resp.text[:300]}")
        return resp.json() if resp.content and "json" in resp.headers.get("Content-Type", "json") else None

    def wait_until_ready(self, attempts: int = 60, delay: float = 5.0) -> None:
        for _ in range(attempts):
            try:
                if self.http.get(f"{self.url}/api/health", timeout=10).json().get("status") == "ok":
                    return
            except (requests.RequestException, ValueError):
                pass
            time.sleep(delay)
        raise RuntimeError(f"Metabase at {self.url} did not become healthy")

    def login(self, email: str, password: str, site_name: str = "SkyFlow") -> None:
        props = self.call("GET", "/session/properties")
        if not props.get("has-user-setup") and props.get("setup-token"):
            log.info("running Metabase first-time setup")
            res = self.call(
                "POST",
                "/setup",
                json={
                    "token": props["setup-token"],
                    "user": {
                        "email": email,
                        "password": password,
                        "first_name": "SkyFlow",
                        "last_name": "Admin",
                        "site_name": site_name,
                    },
                    "prefs": {"site_name": site_name, "allow_tracking": False},
                },
            )
            session_id = res["id"]
        else:
            session_id = self.call("POST", "/session", json={"username": email, "password": password})["id"]
        self.http.headers["X-Metabase-Session"] = session_id

    # ---------------------------------------------------------------- objects
    def ensure_database(self, name: str, pg_url: str) -> int:
        dbs = self.call("GET", "/database")
        dbs = dbs.get("data", dbs) if isinstance(dbs, dict) else dbs
        for db in dbs:
            if db["name"] == name:
                return db["id"]
        u = urlparse(pg_url.replace("postgresql+psycopg2://", "postgresql://"))
        db = self.call(
            "POST",
            "/database",
            json={
                "engine": "postgres",
                "name": name,
                "is_full_sync": True,
                "details": {
                    "host": u.hostname,
                    "port": u.port or 5432,
                    "dbname": u.path.lstrip("/"),
                    "user": u.username,
                    "password": u.password,
                    "ssl": False,
                    "schema-filters-type": "inclusion",
                    "schema-filters-patterns": "gold",
                },
            },
        )
        return db["id"]

    def ensure_collection(self, name: str) -> int:
        for c in self.call("GET", "/collection"):
            if c.get("name") == name and not c.get("archived"):
                return c["id"]
        return self.call("POST", "/collection", json={"name": name, "color": "#509EE3"})["id"]

    def collection_items(self, collection_id: int, model: str) -> dict[str, int]:
        res = self.call("GET", f"/collection/{collection_id}/items", params={"models": model})
        items = res.get("data", res) if isinstance(res, dict) else res
        return {i["name"]: i["id"] for i in items}

    def upsert_card(
        self, existing: dict[str, int], collection_id: int, db_id: int, spec: dict[str, Any]
    ) -> int:
        body = {
            "name": spec["name"],
            "collection_id": collection_id,
            "display": spec.get("display", "table"),
            "dataset_query": {"type": "native", "database": db_id, "native": {"query": spec["sql"].strip()}},
            "visualization_settings": spec.get("viz", {}),
            "description": spec.get("description"),
        }
        if spec["name"] in existing:
            card_id = existing[spec["name"]]
            self.call("PUT", f"/card/{card_id}", json=body)
            return card_id
        return self.call("POST", "/card", json=body)["id"]

    def upsert_dashboard(
        self, existing: dict[str, int], collection_id: int, spec: dict[str, Any], card_ids: list[int]
    ) -> int:
        if spec["name"] in existing:
            dash_id = existing[spec["name"]]
        else:
            dash_id = self.call(
                "POST",
                "/dashboard",
                json={
                    "name": spec["name"],
                    "description": spec.get("description"),
                    "collection_id": collection_id,
                },
            )["id"]
        self.call(
            "PUT",
            f"/dashboard/{dash_id}",
            json={
                "description": spec.get("description"),
                "dashcards": layout(spec["cards"], card_ids),
            },
        )
        return dash_id


def layout(cards: list[dict[str, Any]], card_ids: list[int]) -> list[dict[str, Any]]:
    """Flow cards left-to-right on the 24-column grid, wrapping to a new row when full."""
    out, row, col, row_height = [], 0, 0, 0
    for i, (spec, card_id) in enumerate(zip(cards, card_ids, strict=True)):
        w, h = spec.get("size", [12, 6])
        if col + w > GRID_WIDTH:
            row, col, row_height = row + row_height, 0, 0
        out.append(
            {
                "id": -(i + 1),
                "card_id": card_id,
                "row": row,
                "col": col,
                "size_x": w,
                "size_y": h,
                "parameter_mappings": [],
                "visualization_settings": {},
            }
        )
        col += w
        row_height = max(row_height, h)
    return out


def load_spec(path: str = SPEC_FILE) -> dict[str, Any]:
    with resolve_path(path).open() as fh:
        return yaml.safe_load(fh)


def provision(
    client: MetabaseClient | None = None, spec: dict[str, Any] | None = None, wait: bool = True
) -> dict[str, Any]:
    settings = load_settings()
    mb = settings["metabase"]
    url = os.environ.get(mb["url_env"], "http://metabase:3000")
    email = os.environ.get(mb["admin_email_env"])
    password = os.environ.get(mb["admin_password_env"])
    pg_url = os.environ.get(settings["warehouse"]["postgres_url_env"])
    if not (email and password and pg_url):
        raise RuntimeError(
            "METABASE_ADMIN_EMAIL, METABASE_ADMIN_PASSWORD and SKYFLOW_WAREHOUSE_URL are required"
        )
    client = client or MetabaseClient(url)
    if wait:
        client.wait_until_ready()
    client.login(email, password)
    db_id = client.ensure_database(mb.get("database_name", "SkyFlow Warehouse"), pg_url)
    client.call("POST", f"/database/{db_id}/sync_schema")
    client.call("POST", f"/database/{db_id}/rescan_values")
    spec = spec or load_spec()
    coll = client.ensure_collection(spec.get("collection", "SkyFlow"))
    cards = client.collection_items(coll, "card")
    dashboards = client.collection_items(coll, "dashboard")
    out = {"database_id": db_id, "collection_id": coll, "dashboards": {}}
    for dash in spec["dashboards"]:
        ids = [client.upsert_card(cards, coll, db_id, c) for c in dash["cards"]]
        out["dashboards"][dash["name"]] = client.upsert_dashboard(dashboards, coll, dash, ids)
    log.info("Metabase provisioned: %s", out)
    return out
