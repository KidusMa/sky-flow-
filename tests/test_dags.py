"""DAG integrity: every DAG imports cleanly under Airflow and has the intended schedule/wiring.
Skipped when Airflow is not installed (CI installs it in a dedicated job)."""

import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow.sdk")  # Airflow 3 (the top-level airflow/ folder is a namespace)
DAGS = Path(__file__).resolve().parents[1] / "dags"


@pytest.fixture(scope="module")
def dagbag():
    sys.path.insert(0, str(DAGS))
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS))


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_eight_dags(dagbag):
    assert sorted(dagbag.dag_ids) == [
        "skyflow_01_airports_monthly",
        "skyflow_02_flights_hourly",
        "skyflow_03_weather_hourly",
        "skyflow_04_validation",
        "skyflow_05_silver",
        "skyflow_06_dbt_gold",
        "skyflow_07_dashboards",
        "skyflow_08_ml_features",
    ]


def test_schedules(dagbag):
    t = {d: type(dagbag.dags[d].timetable).__name__ for d in dagbag.dag_ids}
    assert (
        t["skyflow_04_validation"]
        == t["skyflow_05_silver"]
        == t["skyflow_07_dashboards"]
        == t["skyflow_08_ml_features"]
        == "AssetTriggeredTimetable"
    )
    assert dagbag.dags["skyflow_02_flights_hourly"].max_active_runs == 1


def test_opensky_tasks_share_a_pool(dagbag):
    assert {t.pool for t in dagbag.dags["skyflow_02_flights_hourly"].tasks} == {"opensky"}
