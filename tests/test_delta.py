"""Delta Lake table format: MERGE upserts, overwrite, history, and silver schemas."""

from __future__ import annotations

from datetime import UTC, datetime

import pandas as pd
import pytest

pytest.importorskip("deltalake")
import pyarrow.fs as pafs  # noqa: E402
from skyflow.transformation import silver  # noqa: E402
from skyflow.utils.storage import Lake  # noqa: E402


@pytest.fixture
def delta_lake(tmp_path) -> Lake:
    root = tmp_path / "data"
    root.mkdir()
    return Lake(pafs.LocalFileSystem(), str(root), table_format="delta")


def events(ids, delay):
    ts = datetime(2026, 12, 3, 10, tzinfo=UTC)
    return pd.DataFrame(
        {
            "flight_id": ids,
            "delay": [delay] * len(ids),
            "departure_ts": [ts] * len(ids),
            "event_date": [ts.date()] * len(ids),
        }
    )


def test_merge_upserts_instead_of_duplicating(delta_lake):
    delta_lake.write_delta(
        events(["a", "b"], 1), "silver", "flights", merge_keys=["flight_id"], partition_by=["event_date"]
    )
    delta_lake.write_delta(
        events(["b", "c"], 9), "silver", "flights", merge_keys=["flight_id"], partition_by=["event_date"]
    )
    df = delta_lake.read("silver", "flights").sort_values("flight_id")
    assert df["flight_id"].tolist() == ["a", "b", "c"]
    assert df.set_index("flight_id").loc["b", "delay"] == 9  # updated, not appended
    ops = [h["operation"] for h in delta_lake.delta_history("silver", "flights")]
    assert ops[0] == "MERGE" and ops[-1] in ("WRITE", "CREATE TABLE")


def test_overwrite_for_reference_tables_and_time_travel(delta_lake):
    delta_lake.write_delta(pd.DataFrame({"code": ["X", "Y"]}), "silver", "countries")
    delta_lake.write_delta(pd.DataFrame({"code": ["Z"]}), "silver", "countries")
    assert delta_lake.read("silver", "countries")["code"].tolist() == ["Z"]
    assert sorted(delta_lake.read_delta("silver", "countries", version=0)["code"]) == ["X", "Y"]


def test_ensure_silver_schemas_creates_empty_delta_tables(delta_lake):
    created = silver.ensure_silver_schemas(delta_lake)
    assert "flights_history" in created
    assert delta_lake.exists("silver", "flights") and delta_lake.read("silver", "flights").empty
