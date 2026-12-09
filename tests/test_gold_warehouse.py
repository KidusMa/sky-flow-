"""End to end on fixtures: bronze -> silver -> dbt gold (DuckDB, with dbt tests) -> PostgreSQL."""

import os

import duckdb
import pytest
from skyflow.transformation import silver
from skyflow.warehouse import loader
from skyflow.warehouse.dbt_runner import run_dbt

from tests.conftest import FIXTURE_DAY


@pytest.fixture(scope="module")
def gold(tmp_path_factory):
    import copy

    import pyarrow.fs as pafs
    from skyflow.utils.config import load_settings
    from skyflow.utils.storage import Lake

    from tests import conftest

    tmp = tmp_path_factory.mktemp("gold")
    settings = copy.deepcopy(load_settings())
    settings["storage"]["local_root"] = str(tmp / "data")
    settings["warehouse"]["duckdb_path"] = str(tmp / "data" / "gold" / "test.duckdb")
    (tmp / "data").mkdir()
    lake = Lake(pafs.LocalFileSystem(), str(tmp / "data"))
    conftest.fill_bronze(lake)
    silver.build_reference(lake)
    silver.build_events(lake, FIXTURE_DAY)
    silver.ensure_silver_schemas(lake)
    summary = run_dbt(
        ["build", "--target-path", str(tmp / "target"), "--log-path", str(tmp / "logs")], settings
    )
    return {"summary": summary, "duckdb": settings["warehouse"]["duckdb_path"], "lake": lake}


pytestmark = pytest.mark.dbt


def q(gold, sql):
    con = duckdb.connect(gold["duckdb"], read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def test_dbt_build_passes_all_models_and_tests(gold):
    assert gold["summary"]["success"]
    assert not gold["summary"]["failures"]
    assert gold["summary"]["statuses"].get("pass", 0) > 40


def test_star_schema_tables_exist(gold):
    names = {
        r[0] for r in q(gold, "select table_name from information_schema.tables where table_schema='gold'")
    }
    assert {
        "fact_flights",
        "fact_weather",
        "fact_delay",
        "fact_routes",
        "dim_airport",
        "dim_country",
        "dim_airline",
        "dim_aircraft",
        "dim_time",
    } <= names


def test_flights_link_to_dimensions(gold):
    rows = q(
        gold,
        """select a.airport_code, al.airline_name, count(*)
                     from gold.fact_flights f join gold.dim_airport a on a.airport_key = f.departure_airport_key
                     join gold.dim_airline al using (airline_key) group by 1, 2 order by 3 desc""",
    )
    assert rows[0] == ("ADD", "Ethiopian Airlines", 4)


def test_delay_against_route_median(gold):
    rows = q(
        gold,
        """select actual_duration_minutes, expected_duration_minutes, delay_minutes, is_delayed
                     from gold.fact_delay d join gold.dim_airport a on a.airport_key = d.arrival_airport_key
                     where a.airport_code = 'NBO' order by 1""",
    )
    assert [r[0] for r in rows] == [125, 140, 190]
    assert all(r[1] == 140 for r in rows)
    assert rows[-1][2:] == (50.0, True)


def test_weather_joined_to_departures(gold):
    rows = q(
        gold,
        """select w.weather_condition, w.wind_speed_kt from gold.fact_flights f
                     join gold.fact_weather w on w.weather_key = f.departure_weather_key
                     where f.callsign = 'ETH308' and f.duration_minutes = 140""",
    )
    assert rows == [("Thunderstorm", 25)]


def test_marts_answer_questions(gold):
    top = q(gold, "select airport_code from gold.mart_airport_traffic order by total_movements desc limit 1")
    assert top == [("LHR",)]  # 4 arrivals + 1 departure
    hours = q(gold, "select count(*) from gold.mart_hourly_traffic")
    assert hours[0][0] > 0


def test_export_gold_parquet(gold):
    paths = loader.export_gold_parquet(gold["lake"], gold["duckdb"])
    assert any(p.endswith("fact_flights.parquet") for p in paths)


def test_pg_type_mapping():
    assert loader.pg_type("VARCHAR") == "TEXT"
    assert loader.pg_type("TIMESTAMP WITH TIME ZONE") == "TIMESTAMPTZ"
    assert loader.pg_type("DECIMAL(18,3)") == "NUMERIC(18,3)"
    with pytest.raises(ValueError):
        loader._ident('x"; drop table y; --')


@pytest.mark.postgres
def test_load_into_postgres(gold):
    url = os.environ.get("SKYFLOW_TEST_PG_URL")
    if not url:
        pytest.skip("set SKYFLOW_TEST_PG_URL to run the PostgreSQL load test")
    counts = loader.load_gold_to_postgres(url, gold["duckdb"], schema="gold_test")
    assert counts["fact_flights"] == 8
    import psycopg2

    pg = psycopg2.connect(url.replace("postgresql+psycopg2://", "postgresql://"))
    pg.autocommit = True  # no open transaction holding locks while the loader swaps schemas
    try:
        with pg.cursor() as cur:
            cur.execute(
                "select count(*) from gold_test.fact_flights f join gold_test.dim_airport a "
                "on a.airport_key = f.departure_airport_key"
            )
            assert cur.fetchone()[0] == 8
            cur.execute(
                "select count(*) from information_schema.table_constraints "
                "where table_schema = 'gold_test' and constraint_type = 'FOREIGN KEY'"
            )
            assert cur.fetchone()[0] >= 10
            # a second load swaps schemas atomically
            assert loader.load_gold_to_postgres(url, gold["duckdb"], schema="gold_test")["fact_flights"] == 8
            cur.execute("drop schema gold_test cascade")
    finally:
        pg.close()
