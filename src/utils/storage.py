"""Storage abstraction for the medallion lake.

Two interchangeable backends sit behind :class:`Lake`:

* ``local`` (default): Parquet files on the local filesystem under ``data/``.
* ``minio``: the same layout in a MinIO (S3-compatible) bucket, via pyarrow's S3 filesystem.

Every dataset lives at ``<layer>/<dataset>/`` and, when partitioned, under Hive-style
``year=YYYY/month=MM/day=DD/`` folders so DuckDB, Spark and pandas can prune partitions.
"""

from __future__ import annotations

import contextlib
import json
import os
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq
from skyflow.utils.config import load_settings, resolve_path
from skyflow.utils.logging import get_logger

log = get_logger(__name__)

LAYERS = ("bronze", "silver", "gold", "quality", "quarantine")


def partition_path(ts: datetime) -> str:
    return f"year={ts:%Y}/month={ts:%m}/day={ts:%d}"


@dataclass
class Lake:
    filesystem: pafs.FileSystem
    root: str  # path inside the filesystem (local dir or "bucket/prefix")
    backend: str = "local"
    table_format: str = "parquet"  # silver tables: "parquet" files or "delta" (ACID, MERGE, time travel)
    storage_options: dict[str, str] | None = None  # delta-rs object-store options for S3/MinIO

    # ------------------------------------------------------------------ paths
    def dataset_dir(self, layer: str, dataset: str) -> str:
        if layer not in LAYERS:
            raise ValueError(f"unknown layer {layer!r}; expected one of {LAYERS}")
        return f"{self.root.rstrip('/')}/{layer}/{dataset}"

    def uri(self, layer: str, dataset: str) -> str:
        """A URI DuckDB/dbt can read (local path or s3://)."""
        path = self.dataset_dir(layer, dataset)
        return path if self.backend == "local" else f"s3://{path}"  # minio and s3

    # ------------------------------------------------------------------ delta
    def is_delta(self, layer: str, dataset: str) -> bool:
        info = self.filesystem.get_file_info(f"{self.dataset_dir(layer, dataset)}/_delta_log")
        return info.type == pafs.FileType.Directory

    def write_delta(
        self,
        df: pd.DataFrame,
        layer: str,
        dataset: str,
        merge_keys: list[str] | None = None,
        partition_by: list[str] | None = None,
    ) -> dict[str, Any]:
        """ACID write to a Delta table.

        Without ``merge_keys`` the table is atomically replaced (a new version; old ones stay readable
        via time travel). With ``merge_keys`` rows are upserted with MERGE, so re-processing a day
        updates existing rows instead of duplicating them.
        """
        from deltalake import DeltaTable, write_deltalake

        uri = self.uri(layer, dataset)
        table = pa.Table.from_pandas(df, preserve_index=False)
        # Delta has no tz-aware nanosecond type distinction issues with us/UTC; normalise timestamps
        table = table.cast(
            pa.schema(
                [
                    pa.field(f.name, pa.timestamp("us", tz="UTC")) if pa.types.is_timestamp(f.type) else f
                    for f in table.schema
                ]
            )
        )
        opts = self.storage_options or None
        if merge_keys and self.is_delta(layer, dataset):
            predicate = " AND ".join(f"t.{k} = s.{k}" for k in merge_keys)
            stats = (
                DeltaTable(uri, storage_options=opts)
                .merge(table, predicate=predicate, source_alias="s", target_alias="t")
                .when_matched_update_all()
                .when_not_matched_insert_all()
                .execute()
            )
            log.info("delta merge %s: %s", uri, stats)
            return dict(stats)
        if self.backend == "local":
            self.filesystem.create_dir(self.dataset_dir(layer, dataset), recursive=True)
        write_deltalake(
            uri,
            table,
            mode="overwrite",
            schema_mode="overwrite",
            partition_by=partition_by,
            storage_options=opts,
        )
        log.info("delta overwrite %s: %d rows", uri, len(df))
        return {"num_output_rows": len(df)}

    def read_delta(
        self, layer: str, dataset: str, version: int | None = None, filters: list[tuple] | None = None
    ) -> pd.DataFrame:
        from deltalake import DeltaTable

        dt = DeltaTable(
            self.uri(layer, dataset), storage_options=self.storage_options or None, version=version
        )
        return dt.to_pandas(filters=filters)

    def delta_history(self, layer: str, dataset: str) -> list[dict[str, Any]]:
        from deltalake import DeltaTable

        return DeltaTable(self.uri(layer, dataset), storage_options=self.storage_options or None).history()

    # ----------------------------------------------------------------- writes
    def write(
        self,
        df: pd.DataFrame,
        layer: str,
        dataset: str,
        partition_ts: datetime | None = None,
        mode: str = "append",
        basename: str | None = None,
    ) -> str:
        """Write ``df`` as one Parquet file.

        ``partition_ts`` set -> file goes to year=/month=/day= folders (append-only, bronze style).
        ``mode='overwrite'`` -> existing files of the dataset (or of that day partition) are removed first.
        Returns the written file path.
        """
        base = self.dataset_dir(layer, dataset)
        target_dir = f"{base}/{partition_path(partition_ts)}" if partition_ts else base
        if mode == "overwrite":
            self._delete_dir(target_dir if partition_ts else base)
        elif mode != "append":
            raise ValueError("mode must be 'append' or 'overwrite'")
        self.filesystem.create_dir(target_dir, recursive=True)
        stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S")
        name = basename or f"{dataset}_{stamp}_{uuid.uuid4().hex[:8]}.parquet"
        path = f"{target_dir}/{name}"
        table = pa.Table.from_pandas(df, preserve_index=False)
        pq.write_table(table, path, filesystem=self.filesystem, compression="zstd")
        log.info("wrote %s rows to %s", len(df), path)
        return path

    def write_json(self, obj: Any, layer: str, name: str) -> str:
        path = f"{self.root.rstrip('/')}/{layer}/{name}"
        self.filesystem.create_dir(path.rsplit("/", 1)[0], recursive=True)
        with self.filesystem.open_output_stream(path) as fh:
            fh.write(json.dumps(obj, indent=2, default=str).encode())
        return path

    # ------------------------------------------------------------------ reads
    def exists(self, layer: str, dataset: str) -> bool:
        info = self.filesystem.get_file_info(self.dataset_dir(layer, dataset))
        if info.type != pafs.FileType.Directory:
            return False
        return self.is_delta(layer, dataset) or bool(self.list_files(layer, dataset))

    def list_files(self, layer: str, dataset: str) -> list[str]:
        base = self.dataset_dir(layer, dataset)
        if self.filesystem.get_file_info(base).type != pafs.FileType.Directory:
            return []
        sel = pafs.FileSelector(base, recursive=True)
        return sorted(
            f.path
            for f in self.filesystem.get_file_info(sel)
            if f.type == pafs.FileType.File and f.path.endswith(".parquet")
        )

    def read(
        self,
        layer: str,
        dataset: str,
        since: datetime | None = None,
        until: datetime | None = None,
        latest_partition_only: bool = False,
        latest_snapshot_only: bool = False,
    ) -> pd.DataFrame:
        """Read a dataset. Partition filters use the year/month/day folder names.

        ``latest_snapshot_only`` reads just the newest file: for full-snapshot sources (airports,
        airlines, ...) where a re-run on the same day must not double every row.
        """
        if self.is_delta(layer, dataset):
            filters = None
            if since or until:
                lo = (since or datetime(1900, 1, 1)).date()
                hi = (until or datetime(2999, 1, 1)).date()
                filters = [("event_date", ">=", lo), ("event_date", "<=", hi)]
                try:
                    return self.read_delta(layer, dataset, filters=filters)
                except Exception:  # noqa: BLE001 - table without event_date partition column
                    return self.read_delta(layer, dataset)
            return self.read_delta(layer, dataset)
        files = self.list_files(layer, dataset)
        if not files:
            return pd.DataFrame()
        if latest_snapshot_only:
            infos = self.filesystem.get_file_info(files)
            files = [max(infos, key=lambda i: (i.mtime_ns or 0, i.path)).path]

        def day_of(path: str) -> str | None:
            parts = dict(p.split("=", 1) for p in path.split("/") if "=" in p)
            if {"year", "month", "day"} <= parts.keys():
                return f"{parts['year']}-{parts['month']}-{parts['day']}"
            return None

        if latest_partition_only:
            days = [d for d in map(day_of, files) if d]
            if days:
                last = max(days)
                files = [f for f in files if day_of(f) == last]
        if since or until:
            lo = since.strftime("%Y-%m-%d") if since else "0000-00-00"
            hi = until.strftime("%Y-%m-%d") if until else "9999-99-99"
            files = [f for f in files if (d := day_of(f)) is None or lo <= d <= hi]
        if not files:
            return pd.DataFrame()
        tables = [pq.read_table(f, filesystem=self.filesystem) for f in files]
        table = pa.concat_tables(tables, promote_options="permissive")
        df = table.to_pandas()
        # drop Hive partition columns pyarrow may infer; we keep our own timestamps
        return df.drop(
            columns=[
                c for c in ("year", "month", "day") if c in df.columns and c not in tables[0].schema.names
            ]
        )

    def read_dataset(self, layer: str, dataset: str) -> ds.Dataset:
        return ds.dataset(
            self.dataset_dir(layer, dataset),
            filesystem=self.filesystem,
            format="parquet",
            partitioning="hive",
        )

    # ------------------------------------------------------------- internals
    def _delete_dir(self, path: str) -> None:
        if self.filesystem.get_file_info(path).type == pafs.FileType.Directory:
            self.filesystem.delete_dir(path)

    def read_bytes(self, path: str) -> bytes:
        with self.filesystem.open_input_stream(path) as fh:
            return fh.read()


def build_lake(settings: dict[str, Any] | None = None) -> Lake:
    settings = settings or load_settings()
    cfg = settings["storage"]
    backend = cfg.get("backend", "local").lower()
    table_format = cfg.get("table_format", "parquet").lower()
    if table_format not in ("parquet", "delta"):
        raise ValueError(f"unsupported table_format {table_format!r} (use 'parquet' or 'delta')")
    if backend == "local":
        root = resolve_path(cfg.get("local_root", "data"))
        root.mkdir(parents=True, exist_ok=True)
        return Lake(pafs.LocalFileSystem(), str(root), backend="local", table_format=table_format)
    if backend == "minio":
        m = cfg["minio"]
        endpoint = m["endpoint"]
        scheme = "https" if endpoint.startswith("https") else "http"
        fs = pafs.S3FileSystem(
            access_key=os.environ.get(m.get("access_key_env", "MINIO_ROOT_USER")),
            secret_key=os.environ.get(m.get("secret_key_env", "MINIO_ROOT_PASSWORD")),
            endpoint_override=endpoint.split("://", 1)[-1],
            scheme=scheme,
            region=m.get("region", "us-east-1"),
        )
        bucket = m["bucket"]
        # bucket may exist already or creation may be forbidden; real problems surface on write
        with contextlib.suppress(OSError):
            fs.create_dir(bucket)
        opts = {
            "AWS_ENDPOINT_URL": endpoint,
            "AWS_REGION": m.get("region", "us-east-1"),
            "AWS_ALLOW_HTTP": "true" if scheme == "http" else "false",
            "AWS_ACCESS_KEY_ID": os.environ.get(m.get("access_key_env", "MINIO_ROOT_USER"), ""),
            "AWS_SECRET_ACCESS_KEY": os.environ.get(m.get("secret_key_env", "MINIO_ROOT_PASSWORD"), ""),
            "conditional_put": "etag",
        }
        return Lake(fs, bucket, backend="minio", table_format=table_format, storage_options=opts)
    if backend == "s3":  # AWS S3 with the default credential chain (instance role, env, profile)
        s3 = cfg.get("s3", {})
        region = s3.get("region") or os.environ.get("AWS_REGION", "us-east-1")
        fs = pafs.S3FileSystem(region=region)
        bucket = s3.get("bucket") or os.environ["SKYFLOW_LAKE_BUCKET"]
        return Lake(
            fs,
            bucket,
            backend="s3",
            table_format=table_format,
            storage_options={"AWS_REGION": region, "conditional_put": "etag"},
        )
    raise ValueError(f"unsupported storage backend {backend!r} (use 'local', 'minio' or 's3')")
