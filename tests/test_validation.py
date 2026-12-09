import pandas as pd
import pytest
from skyflow.transformation import silver
from skyflow.validation import runner


def test_suites_file_parses_and_every_expectation_exists():
    for dataset, specs in runner.load_suites().items():
        for spec in specs:
            runner._class_for(spec["type"])  # raises on typos
        assert specs, dataset


def test_bronze_gate_tolerates_then_silver_gate_is_strict(bronze_lake):
    std = silver.standardize_flight_states(bronze_lake.read("bronze", "flight_states"))
    specs = runner.load_suites()["flight_states"]
    bronze = runner.validate_frame(std, "flight_states", "bronze", specs=specs)
    # one row has latitude 95: a *critical* range check without tolerance fails
    assert not bronze.success
    assert "expect_column_values_to_be_between(latitude)" in bronze.critical_failures
    cleaned = silver.clean_flight_states(std).clean
    assert runner.validate_frame(cleaned, "flight_states", "silver", specs=specs).success


def test_referential_check_airport_exists():
    df = pd.DataFrame(
        {
            "flight_id": ["a", "b"],
            "icao24": ["x", "y"],
            "duration_minutes": [10.0, 20.0],
            "departure_airport_icao": ["HAAB", "QQQQ"],
            "arrival_airport_icao": ["EGLL", None],
        }
    )
    specs = [
        {
            "type": "expect_column_values_to_be_in_set",
            "column": "departure_airport_icao",
            "value_set_from": "airports.icao_code",
            "critical": True,
        }
    ]
    out = runner.validate_frame(
        df, "flights", "silver", reference_sets={"airports.icao_code": {"HAAB", "EGLL"}}, specs=specs
    )
    assert out.critical_failures == ["expect_column_values_to_be_in_set(departure_airport_icao)"]
    assert out.results[0]["unexpected_percent"] == pytest.approx(50.0)


def test_missing_reference_skips_check():
    specs = [{"type": "expect_column_values_to_be_in_set", "column": "c", "value_set_from": "nope.c"}]
    assert runner.validate_frame(pd.DataFrame({"c": [1]}), "x", "bronze", {}, specs).success


def test_enforce_raises_only_on_critical():
    ok = runner.ValidationOutcome("a", "bronze", False, [], [{"success": False}])
    runner.enforce([ok])
    bad = runner.ValidationOutcome("b", "bronze", False, ["expect_x(col)"])
    with pytest.raises(runner.ValidationFailed, match="b: expect_x"):
        runner.enforce([bad])
    runner.enforce([bad], fail_on_critical=False)


def test_results_recorded(lake):
    out = runner.validate_frame(pd.DataFrame({"country_code": ["ET", "US"]}), "countries", "silver")
    runner.record(lake, [out])
    log = lake.read("quality", "validation_results")
    assert set(log["dataset"]) == {"countries"} and log["success"].all()
