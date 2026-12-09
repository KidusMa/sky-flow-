"""Spark backfill job: the flight_id must match the Python pipeline's stable_id (skipped without pyspark)."""

from __future__ import annotations

import importlib.util
import shutil
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")
if not shutil.which("java") and not __import__("os").environ.get("JAVA_HOME"):
    pytest.skip("Spark needs Java", allow_module_level=True)

JOB = Path(__file__).resolve().parents[1] / "spark_jobs" / "historical_flights.py"


@pytest.fixture(scope="module")
def job():
    spec = importlib.util.spec_from_file_location("historical_flights", JOB)
    mod = importlib.util.module_from_spec(spec)
    sys.modules["historical_flights"] = mod
    spec.loader.exec_module(mod)
    return mod


@pytest.fixture(scope="module")
def spark(job):
    session = job.build_session("parquet", "local[1]")
    yield session
    session.stop()


def test_transform_matches_python_ids_and_filters(job, spark, tmp_path):
    from skyflow.transformation.silver import stable_id

    csv = tmp_path / "flightlist.csv"
    csv.write_text(
        "callsign,number,icao24,registration,typecode,origin,destination,firstseen,lastseen,day,"
        "latitude_1,longitude_1,altitude_1,latitude_2,longitude_2,altitude_2\n"
        "BAW123 ,,4ca123,G-ABCD,A320,EGLL,LFPG,2026-01-05 10:00:00+00:00,2026-01-05 11:10:00+00:00,"
        "2026-01-05 00:00:00+00:00,51.4,-0.4,1000,49.0,2.5,900\n"
        # duplicate of the first row
        "BAW123 ,,4ca123,G-ABCD,A320,EGLL,LFPG,2026-01-05 10:00:00+00:00,2026-01-05 11:10:00+00:00,"
        "2026-01-05 00:00:00+00:00,51.4,-0.4,1000,49.0,2.5,900\n"
        # landing before take-off: rejected
        "XYZ1,,abc999,,,KJFK,KBOS,2026-01-05 12:00:00+00:00,2026-01-05 11:00:00+00:00,"
        "2026-01-05 00:00:00+00:00,,,,,,\n"
    )
    raw = spark.read.csv(str(csv), header=True, schema=job.INPUT_SCHEMA)
    rows = job.transform(raw).collect()
    assert len(rows) == 1
    first_unix = 1767607200  # 2026-01-05 10:00:00 UTC
    assert rows[0]["flight_id"] == stable_id("4ca123", float(first_unix))
    assert rows[0]["callsign"] == "BAW123"
