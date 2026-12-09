"""Kafka producer (OpenSky -> topic) and consumer (topic -> bronze micro-batches).

Delivery semantics: the producer is idempotent (``enable.idempotence``) and keys messages by
``icao24`` so one aircraft's positions stay ordered within a partition. The consumer commits
offsets only *after* a micro-batch is durably written to bronze, giving at-least-once delivery;
the occasional duplicate after a crash is removed by silver's (icao24, snapshot_ts) dedupe.
"""

from __future__ import annotations

import contextlib
import json
import os
import signal
import time
from collections.abc import Callable, Iterable
from datetime import UTC, datetime
from typing import Any

import pandas as pd
from skyflow.ingestion.base import add_bronze_metadata
from skyflow.ingestion.opensky import STATE_FIELDS, OpenSkyClient
from skyflow.utils import metrics
from skyflow.utils.config import load_settings
from skyflow.utils.http import RateLimitExceeded
from skyflow.utils.logging import get_logger
from skyflow.utils.storage import Lake, build_lake

log = get_logger(__name__)
COLUMNS = ["snapshot_time", *STATE_FIELDS]


def poll_interval(settings: dict[str, Any]) -> float:
    s, o = settings["streaming"], settings["sources"]["opensky"]
    budget = float(o.get("daily_credit_budget", 400))
    cost = 1.0 if o.get("bbox") else float(s.get("credits_per_call", 4))
    return max(float(s.get("min_poll_seconds", 10)), 86400.0 / max(budget / cost, 1.0))


def bootstrap(settings: dict[str, Any]) -> str:
    servers = os.environ.get(settings["streaming"].get("bootstrap_servers_env", "KAFKA_BOOTSTRAP_SERVERS"))
    if not servers:
        raise RuntimeError("KAFKA_BOOTSTRAP_SERVERS is not set")
    return servers


def state_messages(snapshot_time: int | None, frame: pd.DataFrame) -> Iterable[tuple[str, bytes]]:
    for row in frame.to_dict("records"):
        row["snapshot_time"] = snapshot_time
        clean = {k: (None if isinstance(v, float) and pd.isna(v) else v) for k, v in row.items()}
        yield str(row["icao24"]), json.dumps(clean, default=str).encode()


class _Stop:
    def __init__(self) -> None:
        self.stop = False
        for sig in (signal.SIGINT, signal.SIGTERM):
            with contextlib.suppress(ValueError):  # not in the main thread (tests)
                signal.signal(sig, self._handle)

    def _handle(self, *_: Any) -> None:
        self.stop = True


def run_producer(
    settings: dict[str, Any] | None = None,
    producer=None,
    fetch: Callable[[], tuple[int | None, pd.DataFrame]] | None = None,
    max_polls: int | None = None,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Poll OpenSky and publish every state vector. Returns the number of messages sent."""
    settings = settings or load_settings()
    cfg = settings["streaming"]
    if producer is None:
        from confluent_kafka import Producer

        producer = Producer(
            {
                "bootstrap.servers": bootstrap(settings),
                "enable.idempotence": True,
                "compression.type": "zstd",
                "linger.ms": 200,
            }
        )
    if fetch is None:
        client = OpenSkyClient(settings)
        bbox = settings["sources"]["opensky"].get("bbox")

        def fetch() -> tuple[int | None, pd.DataFrame]:
            return client.get_states(bbox)

    interval, stopper, sent, polls = poll_interval(settings), _Stop(), 0, 0
    log.info("producer: topic=%s interval=%.0fs", cfg["topic"], interval)
    while not stopper.stop and (max_polls is None or polls < max_polls):
        started = time.monotonic()
        try:
            snapshot, frame = fetch()
            for key, value in state_messages(snapshot, frame):
                producer.produce(cfg["topic"], key=key.encode(), value=value)
                producer.poll(0)
                sent += 1
            producer.flush(30)
            metrics.incr("stream_messages_produced", len(frame))
            log.info("produced %d states (snapshot %s)", len(frame), snapshot)
        except RateLimitExceeded as exc:
            wait = min(exc.retry_after or interval, 3600)
            log.warning("OpenSky credits exhausted; sleeping %.0fs", wait)
            sleep(wait)
        polls += 1
        if max_polls is None or polls < max_polls:
            sleep(max(0.0, interval - (time.monotonic() - started)))
    producer.flush(30)
    return sent


def messages_to_frame(values: list[bytes]) -> pd.DataFrame:
    rows = [json.loads(v) for v in values]
    df = pd.DataFrame(rows)
    for col in COLUMNS:
        if col not in df:
            df[col] = None
    df = df[COLUMNS]
    df["sensors"] = df["sensors"].astype("string")
    return df


def write_batch(lake: Lake, values: list[bytes], topic: str) -> str | None:
    if not values:
        return None
    now = datetime.now(UTC)
    df = add_bronze_metadata(messages_to_frame(values), f"kafka://{topic}", now)
    path = lake.write(df, "bronze", "flight_states", partition_ts=now)
    metrics.incr("rows_ingested", len(df), dataset="flight_states")
    metrics.gauge("last_ingest_timestamp", now.timestamp(), dataset="flight_states")
    return path


def run_consumer(
    settings: dict[str, Any] | None = None,
    consumer=None,
    lake: Lake | None = None,
    max_batches: int | None = None,
    idle_timeout: float | None = None,
) -> int:
    """Consume the topic and write bronze micro-batches; commit offsets after each write."""
    settings = settings or load_settings()
    cfg = settings["streaming"]
    lake = lake or build_lake(settings)
    if consumer is None:
        from confluent_kafka import Consumer

        consumer = Consumer(
            {
                "bootstrap.servers": bootstrap(settings),
                "group.id": cfg["consumer_group"],
                "enable.auto.commit": False,
                "auto.offset.reset": "earliest",
            }
        )
    consumer.subscribe([cfg["topic"]])
    flush_s, flush_n = float(cfg.get("flush_seconds", 60)), int(cfg.get("flush_max_messages", 20000))
    buffer: list[bytes] = []
    last_flush = last_msg = time.monotonic()
    batches = written = 0
    stopper = _Stop()
    try:
        while not stopper.stop and (max_batches is None or batches < max_batches):
            msg = consumer.poll(1.0)
            now = time.monotonic()
            if msg is not None and not msg.error():
                buffer.append(msg.value())
                last_msg = now
            elif msg is not None:
                log.warning("kafka error: %s", msg.error())
            idle = idle_timeout is not None and now - last_msg > idle_timeout
            if buffer and (len(buffer) >= flush_n or now - last_flush >= flush_s or idle):
                write_batch(lake, buffer, cfg["topic"])
                consumer.commit(asynchronous=False)  # only after the batch is durable
                metrics.incr("stream_messages_consumed", len(buffer))
                written += len(buffer)
                batches += 1
                buffer, last_flush = [], now
            if idle and not buffer:
                break
    finally:
        consumer.close()
    return written
