from datetime import UTC, datetime

import pandas as pd
import pytest
from skyflow.transformation import silver
from skyflow.transformation.codes import AirportResolver, normalise_name

from tests.conftest import FIXTURE_DAY


@pytest.fixture
def airports(bronze_lake):
    return silver.clean_airports(silver.standardize_airports(bronze_lake.read("bronze", "airport"))).clean


def test_normalise_name():
    assert normalise_name("Bole International Airport") == "bole"
    assert normalise_name(None) is None


def test_airport_codes_resolve_to_canonical_iata(airports):
    r = AirportResolver(airports)
    assert {
        r.resolve(x) for x in ["Bole", "ADD", "HAAB", "haab", "Addis Ababa Bole International Airport"]
    } == {"ADD"}
    # "Heathrow" is a small strip in Texas too; the big airport wins
    assert r.resolve("Heathrow") == "LHR"
    assert r.resolve("\\N") is None and r.resolve("Nowhere Field") is None


def test_feet_converted_to_meters(airports):
    add = airports.set_index("airport_code").loc["ADD"]
    assert add["elevation_ft"] == 7630
    assert add["elevation_m"] == pytest.approx(2325.6, abs=0.1)


def test_airports_invalid_coordinates_and_duplicates_quarantined(bronze_lake):
    res = silver.clean_airports(silver.standardize_airports(bronze_lake.read("bronze", "airport")))
    reasons = res.rejected["reject_reason"].value_counts().to_dict()
    assert reasons == {"invalid_coordinates": 1, "duplicate": 1}
    assert res.clean["airport_code"].is_unique
    assert "XXBAD" not in set(res.clean["ident"])


def test_unknown_country_rejected():
    df = pd.DataFrame(
        {
            "ident": ["A1"],
            "name": ["x"],
            "latitude": [1.0],
            "longitude": [1.0],
            "country_code": ["QQ"],
            "airport_type": ["small_airport"],
            "iata_code": [None],
            "icao_code": [None],
            "airport_id": [1],
        }
    )
    res = silver.clean_airports(df, known_countries={"US"})
    assert res.rejected["reject_reason"].tolist() == ["unknown_country"]


def test_canonical_code_collisions_favour_bigger_airport():
    df = pd.DataFrame(
        {
            "airport_id": [1, 2],
            "ident": ["GIG", "SBGL"],
            "iata_code": [None, "GIG"],
            "icao_code": [None, "SBGL"],
            "airport_type": ["small_airport", "large_airport"],
        }
    )
    out = silver.assign_unique_codes(df).set_index("airport_id")["airport_code"]
    assert out[2] == "GIG" and out[1] == "OA1"


def test_null_airlines_removed(bronze_lake):
    res = silver.clean_airlines(silver.standardize_airlines(bronze_lake.read("bronze", "airline")))
    assert "Ghost Air" not in set(res.clean["airline_name"])
    assert -1 not in set(res.clean["airline_id"])
    assert set(res.rejected["reject_reason"]) == {"null_airline", "no_airline_code"}


def test_routes_with_missing_airports_rejected(bronze_lake, airports):
    std = silver.standardize_routes(bronze_lake.read("bronze", "routes"), AirportResolver(airports))
    res = silver.clean_routes(std)
    assert (res.rejected["reject_reason"] == "missing_airport").sum() == 1  # ADD -> ZZZ
    assert res.clean["route_id"].is_unique


def test_flight_states_clean(bronze_lake):
    res = silver.clean_flight_states(
        silver.standardize_flight_states(bronze_lake.read("bronze", "flight_states"))
    )
    assert set(res.rejected["reject_reason"]) == {"invalid_coordinates", "duplicate"}
    assert len(res.clean) == 3
    eth = res.clean[res.clean["icao24"] == "040123"].iloc[0]
    assert eth["callsign"] == "ETH500" and eth["velocity_kmh"] == pytest.approx(904.7, abs=0.1)
    assert eth["snapshot_ts"] == pd.Timestamp("2026-12-03 10:00", tz="UTC")


def test_flights_clean_and_airline_from_callsign(bronze_lake):
    std = silver.standardize_flights(bronze_lake.read("bronze", "flight"))
    res = silver.clean_flights(
        std, known_airports={"HAAB", "EGLL", "HKJK", "KATL", "KJFK", "EDDF", "OMDB", "LFPG"}
    )
    assert res.rejected["reject_reason"].value_counts().to_dict() == {
        "duplicate": 1,
        "missing_airports": 1,
        "invalid_duration": 1,
    }
    assert (res.clean["duration_minutes"] > 0).all()
    assert res.clean.set_index("callsign").loc["DLH400", "airline_icao"] == "DLH"


def test_weather_units_and_flags(bronze_lake):
    std = silver.standardize_weather(bronze_lake.read("bronze", "weather"))
    res = silver.clean_weather(std)
    assert len(res.clean) == 8 and res.rejected["reject_reason"].tolist() == ["duplicate"]
    w = res.clean.set_index(["station_icao", res.clean["observed_at"].dt.hour])
    storm = w.loc[("HAAB", 7)]
    assert storm["has_thunderstorm"] and storm["is_raining"]
    assert storm["wind_speed_ms"] == pytest.approx(12.86, abs=0.01)
    assert storm["visibility_m"] == pytest.approx(3219, abs=1)
    calm = w.loc[("HAAB", 3)]
    assert calm["wind_variable"] and pd.isna(calm["wind_direction_deg"]) and calm["visibility_sm"] == 10


def test_build_reference_and_events_are_idempotent(bronze_lake):
    silver.build_reference(bronze_lake)
    first = silver.build_events(bronze_lake, FIXTURE_DAY)
    second = silver.build_events(bronze_lake, FIXTURE_DAY)
    assert first == second
    assert len(bronze_lake.read("silver", "flights")) == 8
    assert bronze_lake.exists("quarantine", "flights")


def test_empty_schemas_created_for_missing_sources(lake):
    created = silver.ensure_silver_schemas(lake)
    assert set(created) == {"aircraft_registry", "flight_states", "flights", "flights_history", "weather"}
    assert "duration_minutes" in lake.read("silver", "flights").columns


def test_standardize_does_not_drop_rows(bronze_lake):
    raw = bronze_lake.read("bronze", "flight")
    assert len(silver.standardize_flights(raw)) == len(raw)
    assert datetime(2026, 12, 3, tzinfo=UTC)  # fixture day sanity
