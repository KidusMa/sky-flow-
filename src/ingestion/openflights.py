"""OpenFlights (ODbL): airlines, routes and aircraft types. Files are headerless CSV with '\\N' nulls."""

from __future__ import annotations

from typing import Any

from skyflow.ingestion.base import IngestionResult, download_text, read_csv_as_strings, write_bronze
from skyflow.utils.config import load_settings
from skyflow.utils.http import build_session
from skyflow.utils.storage import Lake, build_lake
from skyflow.utils.timeutils import utcnow

# Column names from https://openflights.org/data.php
COLUMNS = {
    "airlines": ["airline_id", "name", "alias", "iata", "icao", "callsign", "country", "active"],
    "routes": [
        "airline",
        "airline_id",
        "source_airport",
        "source_airport_id",
        "destination_airport",
        "destination_airport_id",
        "codeshare",
        "stops",
        "equipment",
    ],
    "aircraft": ["name", "iata", "icao"],
}
BRONZE_DATASET = {"airlines": "airline", "routes": "routes", "aircraft": "aircraft"}


def parse_dat(text: str, kind: str):
    return read_csv_as_strings(text, header=None, names=COLUMNS[kind], quotechar='"')


def ingest_openflights(
    lake: Lake | None = None, settings: dict[str, Any] | None = None, session=None
) -> list[IngestionResult]:
    settings = settings or load_settings()
    lake = lake or build_lake(settings)
    session = session or build_session(settings)
    cfg = settings["sources"]["openflights"]
    now = utcnow()
    results = []
    for kind, filename in cfg["files"].items():
        urls = [f"{base.rstrip('/')}/{filename}" for base in cfg["base_urls"]]
        text, used = download_text(session, urls, settings["http"])
        df = parse_dat(text, kind)
        results.append(write_bronze(lake, df, BRONZE_DATASET[kind], used, now))
    return results
