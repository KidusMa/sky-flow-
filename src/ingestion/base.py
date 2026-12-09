from __future__ import annotations

import io
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pandas as pd
import requests
from skyflow.utils import metrics
from skyflow.utils.http import request_with_retry
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake

log = get_logger(__name__)


@dataclass
class IngestionResult:
    dataset: str
    rows: int
    path: str | None
    source: str
    detail: dict[str, Any] | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "dataset": self.dataset,
            "rows": self.rows,
            "path": self.path,
            "source": self.source,
            **(self.detail or {}),
        }


def add_bronze_metadata(
    df: pd.DataFrame, source: str, ingested_at: datetime, batch_id: str | None = None
) -> pd.DataFrame:
    """Bronze keeps the payload as received; we only append lineage columns prefixed with '_'."""
    out = df.copy()
    out["_source"] = source
    out["_ingested_at"] = pd.Timestamp(ingested_at)
    out["_batch_id"] = batch_id or uuid.uuid4().hex
    return out


def download_text(session: requests.Session, urls: list[str], http_cfg: dict[str, Any]) -> tuple[str, str]:
    """Try each mirror in turn; return (text, url_used)."""
    last_exc: Exception | None = None
    for url in urls:
        try:
            resp = request_with_retry(
                session,
                "GET",
                url,
                max_retries=http_cfg.get("max_retries", 5),
                backoff_factor=http_cfg.get("backoff_factor", 2.0),
                timeout=http_cfg.get("timeout_seconds", 60),
            )
            resp.encoding = resp.encoding or "utf-8"
            if resp.encoding.lower() in ("iso-8859-1", "latin-1"):
                resp.encoding = "utf-8"  # GitHub raw serves text/plain without charset
            return resp.text, url
        except Exception as exc:  # noqa: BLE001 - try the next mirror
            log.warning("download failed from %s: %s", url, exc)
            last_exc = exc
    raise RuntimeError(f"all mirrors failed: {urls}") from last_exc


def write_bronze(
    lake: Lake,
    df: pd.DataFrame,
    dataset: str,
    source: str,
    ingested_at: datetime,
    detail: dict[str, Any] | None = None,
) -> IngestionResult:
    if df.empty:
        log.warning("no rows for %s from %s; nothing written", dataset, source)
        return IngestionResult(dataset, 0, None, source, detail)
    df = add_bronze_metadata(df, source, ingested_at)
    path = lake.write(df, "bronze", dataset, partition_ts=ingested_at)
    metrics.incr("rows_ingested", len(df), dataset=dataset)
    metrics.gauge("last_ingest_timestamp", ingested_at.timestamp(), dataset=dataset)
    return IngestionResult(dataset, len(df), path, source, detail)


def read_csv_as_strings(text: str, **kwargs: Any) -> pd.DataFrame:
    # keep_default_na=False: OurAirports uses "NA" for North America, which pandas would turn into NaN
    return pd.read_csv(io.StringIO(text), dtype=str, keep_default_na=False, **kwargs)
