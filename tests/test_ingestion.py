from datetime import UTC, datetime

import pandas as pd
import requests
import responses
from skyflow.ingestion.noaa_weather import fetch_metars, select_stations
from skyflow.ingestion.openflights import ingest_openflights, parse_dat
from skyflow.ingestion.opensky import OpenSkyClient, ingest_flights, states_to_frame
from skyflow.ingestion.ourairports import ingest_ourairports

from tests.conftest import fixture_json, fixture_text


@responses.activate
def test_ourairports_falls_back_to_mirror_and_keeps_raw_values(lake, settings):
    a, b = settings["sources"]["ourairports"]["base_urls"]
    responses.get(f"{a}/airports.csv", status=500)
    responses.get(f"{a}/airports.csv", status=500)
    responses.get(f"{a}/airports.csv", status=500)
    responses.get(f"{b}/airports.csv", body=fixture_text("airports.csv"))
    responses.get(f"{a}/countries.csv", body=fixture_text("countries.csv"))
    results = ingest_ourairports(lake, settings)
    assert [r.dataset for r in results] == ["airport", "country"]
    df = lake.read("bronze", "airport")
    assert len(df) == 12 and results[0].source.startswith(b)
    # "NA" (North America) must survive as text, not become NaN
    assert "NA" in set(df["continent"])
    assert {"_source", "_ingested_at", "_batch_id"} <= set(df.columns)
    assert df["latitude_deg"].map(type).eq(str).all()  # bronze = as received


@responses.activate
def test_openflights_headerless_files_keep_null_markers(lake, settings):
    base = settings["sources"]["openflights"]["base_urls"][0]
    for f in ("airlines.dat", "routes.dat", "planes.dat"):
        responses.get(f"{base}/{f}", body=fixture_text(f))
    results = {r.dataset: r.rows for r in ingest_openflights(lake, settings)}
    assert results == {"airline": 10, "routes": 112, "aircraft": 5}
    airlines = lake.read("bronze", "airline")
    assert (airlines["alias"] == "\\N").any()


def test_parse_dat_columns():
    df = parse_dat(fixture_text("routes.dat"), "routes")
    assert list(df.columns)[:3] == ["airline", "airline_id", "source_airport"]
    assert df.loc[df.index[-1], "destination_airport"] == "ZZZ"


def test_states_to_frame_pads_17_field_rows():
    df = states_to_frame(fixture_json("opensky_states.json"))
    assert len(df) == 5
    assert pd.isna(df.loc[1, "category"])  # second row had only 17 fields
    assert df.loc[0, "callsign"] == "ETH500  "
    assert (df["snapshot_time"] == fixture_json("opensky_states.json")["time"]).all()


@responses.activate
def test_opensky_flights_split_into_two_hour_windows_and_404_is_empty(settings):
    url = settings["sources"]["opensky"]["base_url"] + "/flights/all"
    responses.get(
        url, json=fixture_json("opensky_flights.json")[:2], headers={"X-Rate-Limit-Remaining": "390"}
    )
    responses.get(url, status=404)
    client = OpenSkyClient(settings, sleep=lambda s: None)
    df = client.get_flights(datetime(2026, 12, 3, 0, tzinfo=UTC), datetime(2026, 12, 3, 3, tzinfo=UTC))
    calls = [c.request.url for c in responses.calls]
    assert len(calls) == 2 and "begin=1796256000" in calls[0] and "end=1796263200" in calls[0]
    assert len(df) == 2
    assert client.remaining_credits == 390


@responses.activate
def test_opensky_uses_oauth_token_when_credentials_set(settings, monkeypatch):
    monkeypatch.setenv("OPENSKY_CLIENT_ID", "id")
    monkeypatch.setenv("OPENSKY_CLIENT_SECRET", "secret")
    cfg = settings["sources"]["opensky"]
    responses.post(cfg["token_url"], json={"access_token": "tok", "expires_in": 1800})
    responses.get(cfg["base_url"] + "/states/all", json=fixture_json("opensky_states.json"))
    client = OpenSkyClient(settings, sleep=lambda s: None)
    t, df = client.get_states()
    assert client.authenticated and len(df) == 5
    assert responses.calls[1].request.headers["Authorization"] == "Bearer tok"
    assert "client_credentials" in responses.calls[0].request.body


@responses.activate
def test_opensky_429_retry_after_then_success(settings):
    url = settings["sources"]["opensky"]["base_url"] + "/states/all"
    responses.get(url, status=429, headers={"X-Rate-Limit-Retry-After-Seconds": "30"})
    responses.get(url, json=fixture_json("opensky_states.json"))
    slept = []
    client = OpenSkyClient(settings, sleep=slept.append)
    _, df = client.get_states()
    assert 30.0 in slept and len(df) == 5


@responses.activate
def test_ingest_flights_uses_lagged_window(lake, settings):
    url = settings["sources"]["opensky"]["base_url"] + "/flights/all"
    responses.get(url, json=fixture_json("opensky_flights.json"))
    res = ingest_flights(
        lake,
        settings,
        OpenSkyClient(settings, sleep=lambda s: None),
        end=datetime(2026, 12, 4, 10, 30, tzinfo=UTC),
    )
    assert res.detail["window_begin"] == "2026-12-03T09:00:00+00:00"
    assert res.detail["window_end"] == "2026-12-03T10:00:00+00:00"
    assert res.rows == 11


@responses.activate
def test_noaa_batches_station_ids_and_keeps_raw_text(settings):
    settings["sources"]["noaa"]["batch_size"] = 2
    url = settings["sources"]["noaa"]["base_url"]
    responses.get(url, json=fixture_json("metar.json")[:4])
    responses.get(url, status=204)
    df = fetch_metars(["HAAB", "EGLL", "KATL"], settings, session=requests.Session(), sleep=lambda s: None)
    assert len(responses.calls) == 2
    assert "ids=HAAB%2CEGLL" in responses.calls[0].request.url
    assert df.loc[0, "wdir"] == "VRB" and df.loc[0, "visib"] == "10+"
    assert df.loc[0, "clouds"].startswith("[")


def test_station_selection_from_bronze_airports(bronze_lake, settings):
    stations = select_stations(bronze_lake, settings)
    assert {"HAAB", "EGLL", "KJFK"} <= set(stations)
    assert all(len(s) == 4 for s in stations)
