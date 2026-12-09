from __future__ import annotations

import copy
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.fs as pafs
import pytest
from skyflow.utils.config import load_settings
from skyflow.utils.storage import Lake

FIXTURES = Path(__file__).parent / "fixtures"
FIXTURE_DAY = datetime(2026, 12, 3, tzinfo=UTC)


def fixture_text(name: str) -> str:
    return (FIXTURES / name).read_text()


def fixture_json(name: str):
    return json.loads(fixture_text(name))


@pytest.fixture
def settings(tmp_path):
    s = copy.deepcopy(load_settings())
    s["storage"]["backend"] = "local"
    s["storage"]["local_root"] = str(tmp_path / "data")
    s["warehouse"]["duckdb_path"] = str(tmp_path / "data" / "gold" / "test.duckdb")
    s["http"]["max_retries"] = 2
    s["http"]["backoff_factor"] = 0.0
    s["sources"]["opensky"]["min_seconds_between_calls"] = 0
    s["sources"]["noaa"]["max_requests_per_minute"] = 100000
    return s


@pytest.fixture
def lake(tmp_path) -> Lake:
    root = tmp_path / "data"
    root.mkdir(parents=True, exist_ok=True)
    return Lake(pafs.LocalFileSystem(), str(root))


@pytest.fixture
def bronze_lake(lake):
    """A lake whose bronze layer holds every fixture dataset as of FIXTURE_DAY."""
    return fill_bronze(lake)


def fill_bronze(lake):
    import pandas as pd
    from skyflow.ingestion.base import add_bronze_metadata, read_csv_as_strings
    from skyflow.ingestion.noaa_weather import fetch_metars  # noqa: F401 - ensure import works
    from skyflow.ingestion.openflights import parse_dat
    from skyflow.ingestion.opensky import FLIGHT_FIELDS, states_to_frame

    frames = {
        "airport": read_csv_as_strings(fixture_text("airports.csv")),
        "country": read_csv_as_strings(fixture_text("countries.csv")),
        "airline": parse_dat(fixture_text("airlines.dat"), "airlines"),
        "routes": parse_dat(fixture_text("routes.dat"), "routes"),
        "aircraft": parse_dat(fixture_text("planes.dat"), "aircraft"),
        "flight_states": states_to_frame(fixture_json("opensky_states.json")),
        "flight": pd.DataFrame(fixture_json("opensky_flights.json"), columns=FLIGHT_FIELDS),
    }
    metars = pd.DataFrame(fixture_json("metar.json"))
    from skyflow.ingestion.noaa_weather import METAR_FIELDS

    metars = metars[METAR_FIELDS].copy()
    metars["wdir"] = metars["wdir"].astype(str)
    metars["visib"] = metars["visib"].astype(str)
    metars["clouds"] = metars["clouds"].map(json.dumps)
    frames["weather"] = metars
    for name, df in frames.items():
        lake.write(
            add_bronze_metadata(df, f"fixture://{name}", FIXTURE_DAY),
            "bronze",
            name,
            partition_ts=FIXTURE_DAY,
        )
    return lake
