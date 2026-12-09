"""OurAirports (public domain): ~80k airports and the country list."""

from __future__ import annotations

from typing import Any

from skyflow.ingestion.base import IngestionResult, download_text, read_csv_as_strings, write_bronze
from skyflow.utils.config import load_settings
from skyflow.utils.http import build_session
from skyflow.utils.storage import Lake, build_lake
from skyflow.utils.timeutils import utcnow

DATASETS = {"airports.csv": "airport", "countries.csv": "country"}


def ingest_ourairports(
    lake: Lake | None = None, settings: dict[str, Any] | None = None, session=None
) -> list[IngestionResult]:
    settings = settings or load_settings()
    lake = lake or build_lake(settings)
    session = session or build_session(settings)
    cfg = settings["sources"]["ourairports"]
    now = utcnow()
    results = []
    for filename in cfg["files"]:
        urls = [f"{base.rstrip('/')}/{filename}" for base in cfg["base_urls"]]
        text, used = download_text(session, urls, settings["http"])
        df = read_csv_as_strings(text)
        results.append(write_bronze(lake, df, DATASETS.get(filename, filename.split(".")[0]), used, now))
    return results
