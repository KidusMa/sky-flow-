"""NOAA Aviation Weather Center (aviationweather.gov) METAR observations.

Free, global, no API key. Limits: 100 requests/minute; we batch station ids (default 100 per
request) and throttle with :class:`RateLimiter`. Units as delivered: temperature degC, wind knots,
visibility statute miles ("10+" possible), altimeter hPa, precipitation inches.
"""

from __future__ import annotations

import json
import re
from typing import Any

import pandas as pd
from skyflow.ingestion.base import IngestionResult, write_bronze
from skyflow.utils.config import load_settings
from skyflow.utils.http import RateLimiter, build_session, request_with_retry
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake, build_lake
from skyflow.utils.timeutils import utcnow

log = get_logger(__name__)
ICAO_RE = re.compile(r"^[A-Z]{4}$")
METAR_FIELDS = [
    "icaoId",
    "reportTime",
    "obsTime",
    "temp",
    "dewp",
    "wdir",
    "wspd",
    "wgst",
    "visib",
    "altim",
    "slp",
    "wxString",
    "precip",
    "metarType",
    "rawOb",
    "lat",
    "lon",
    "elev",
    "name",
    "clouds",
    "fltCat",
]


def select_stations(lake: Lake, settings: dict[str, Any]) -> list[str]:
    """Pick weather stations = ICAO codes of the configured airport types (from silver, else bronze)."""
    sel = settings["sources"]["noaa"]["station_selection"]
    airports = lake.read("silver", "airports") if lake.exists("silver", "airports") else pd.DataFrame()
    if airports.empty:
        airports = lake.read("bronze", "airport", latest_snapshot_only=True)
        airports = airports.rename(columns={"type": "airport_type"})
        code_col = "icao_code" if "icao_code" in airports else "gps_code"
        airports["icao_code"] = airports[code_col].where(airports[code_col] != "", airports.get("ident"))
    if airports.empty:
        raise RuntimeError("no airports available; run the airports DAG first")
    df = airports[airports["airport_type"].isin(sel.get("airport_types", ["large_airport"]))]
    codes = [c for c in df["icao_code"].dropna().astype(str).str.upper().unique() if ICAO_RE.match(c)]
    return sorted(codes)[: sel.get("max_stations", 600)]


def fetch_metars(stations: list[str], settings: dict[str, Any], session=None, sleep=None) -> pd.DataFrame:
    cfg = settings["sources"]["noaa"]
    session = session or build_session(settings)
    kwargs = {"sleep": sleep} if sleep else {}
    limiter = RateLimiter.per_minute(cfg.get("max_requests_per_minute", 60), **kwargs)
    batch = int(cfg.get("batch_size", 100))
    rows: list[dict[str, Any]] = []
    for i in range(0, len(stations), batch):
        ids = ",".join(stations[i : i + batch])
        resp = request_with_retry(
            session,
            "GET",
            cfg["base_url"],
            params={"ids": ids, "format": "json", "hours": cfg.get("hours_back", 2)},
            limiter=limiter,
            ok_status=(200, 204),
            timeout=settings["http"].get("timeout_seconds", 60),
            **kwargs,
        )
        if resp.status_code == 204 or not resp.content:
            continue
        rows.extend(resp.json() or [])
    if not rows:
        return pd.DataFrame(columns=METAR_FIELDS)
    df = pd.DataFrame(rows)
    for col in METAR_FIELDS:
        if col not in df:
            df[col] = None
    df = df[METAR_FIELDS].copy()
    # mixed-type fields (e.g. wdir 'VRB', visib '10+') stay as raw text in bronze
    for col in ("wdir", "visib"):
        df[col] = df[col].map(
            lambda v: None if v is None or (isinstance(v, float) and pd.isna(v)) else str(v)
        )
    df["clouds"] = df["clouds"].map(lambda v: json.dumps(v) if isinstance(v, list) else None)
    return df


def ingest_weather(
    lake: Lake | None = None,
    settings: dict[str, Any] | None = None,
    session=None,
    stations: list[str] | None = None,
) -> IngestionResult:
    settings = settings or load_settings()
    lake = lake or build_lake(settings)
    stations = stations or select_stations(lake, settings)
    log.info("fetching METARs for %d stations", len(stations))
    df = fetch_metars(stations, settings, session=session)
    return write_bronze(
        lake,
        df,
        "weather",
        settings["sources"]["noaa"]["base_url"],
        utcnow(),
        {"stations_requested": len(stations)},
    )
