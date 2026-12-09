from datetime import UTC, datetime

import pandas as pd
import pytest
from skyflow.utils.config import apply_env_overrides
from skyflow.utils.storage import build_lake, partition_path


def test_env_overrides_are_typed_and_nested():
    cfg = {"storage": {"backend": "local"}, "sources": {"noaa": {"batch_size": 100}}}
    out = apply_env_overrides(
        cfg,
        {
            "SKYFLOW__STORAGE__BACKEND": "minio",
            "SKYFLOW__SOURCES__NOAA__BATCH_SIZE": "50",
            "SKYFLOW__NEW__FLAG": "true",
            "UNRELATED": "x",
        },
    )
    assert out["storage"]["backend"] == "minio"
    assert out["sources"]["noaa"]["batch_size"] == 50
    assert out["new"]["flag"] is True
    assert cfg["storage"]["backend"] == "local"  # input untouched


def test_partition_path_is_hive_style():
    assert partition_path(datetime(2026, 1, 5, tzinfo=UTC)) == "year=2026/month=01/day=05"


def test_write_and_read_partitions(lake):
    d1, d2 = datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC)
    lake.write(pd.DataFrame({"a": [1, 2]}), "bronze", "x", partition_ts=d1)
    lake.write(pd.DataFrame({"a": [3]}), "bronze", "x", partition_ts=d2)
    lake.write(pd.DataFrame({"a": [4]}), "bronze", "x", partition_ts=d2)
    assert sorted(lake.read("bronze", "x")["a"]) == [1, 2, 3, 4]
    assert sorted(lake.read("bronze", "x", latest_partition_only=True)["a"]) == [3, 4]
    assert sorted(lake.read("bronze", "x", since=d1, until=d1)["a"]) == [1, 2]
    assert "year=2026/month=12/day=02" in lake.list_files("bronze", "x")[-1]


def test_overwrite_replaces_partition_only(lake):
    d1, d2 = datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 2, tzinfo=UTC)
    lake.write(pd.DataFrame({"a": [1]}), "silver", "y", partition_ts=d1)
    lake.write(pd.DataFrame({"a": [2]}), "silver", "y", partition_ts=d2)
    lake.write(pd.DataFrame({"a": [9]}), "silver", "y", partition_ts=d2, mode="overwrite")
    assert sorted(lake.read("silver", "y")["a"]) == [1, 9]


def test_unknown_layer_and_backend_rejected(lake, settings):
    with pytest.raises(ValueError):
        lake.dataset_dir("platinum", "x")
    settings["storage"]["backend"] = "ftp"
    with pytest.raises(ValueError):
        build_lake(settings)


def test_missing_dataset_reads_empty(lake):
    assert lake.read("silver", "nothing").empty
    assert not lake.exists("silver", "nothing")


def test_minio_backend_builds_s3_filesystem(settings, monkeypatch):
    import pyarrow.fs as pafs

    monkeypatch.setenv("MINIO_ROOT_USER", "u")
    monkeypatch.setenv("MINIO_ROOT_PASSWORD", "p")
    settings["storage"]["backend"] = "minio"
    settings["storage"]["minio"]["endpoint"] = (
        "http://127.0.0.1:1"  # nothing listening: bucket create is best-effort
    )
    lake = build_lake(settings)
    assert isinstance(lake.filesystem, pafs.S3FileSystem)
    assert lake.uri("silver", "airports") == "s3://skyflow/silver/airports"


def test_latest_snapshot_only_ignores_same_day_reruns(lake):
    import time

    d = datetime(2026, 12, 1, tzinfo=UTC)
    lake.write(pd.DataFrame({"a": [1, 2]}), "bronze", "snap", partition_ts=d)
    time.sleep(0.01)
    lake.write(pd.DataFrame({"a": [3, 4]}), "bronze", "snap", partition_ts=d)
    assert sorted(lake.read("bronze", "snap", latest_snapshot_only=True)["a"]) == [3, 4]
    assert len(lake.read("bronze", "snap", latest_partition_only=True)) == 4
