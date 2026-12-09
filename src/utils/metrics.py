"""Tiny StatsD client for pipeline-health metrics (no dependency, UDP, fire-and-forget).

Enabled when ``SKYFLOW_STATSD_HOST`` is set (the ``monitoring`` compose profile sets it). Metrics go
through the Prometheus statsd-exporter, which maps them to ``skyflow_*`` series with labels.
Name scheme: ``skyflow.<metric>`` with tags in the DogStatsD form ``|#k:v`` (supported by the
exporter), e.g. ``skyflow.rows_ingested:120|c|#dataset:flight``.
"""

from __future__ import annotations

import os
import socket
import time
from collections.abc import Iterator
from contextlib import contextmanager

from skyflow.utils.logging import get_logger

log = get_logger(__name__)
_sock: socket.socket | None = None


def _target() -> tuple[str, int] | None:
    host = os.environ.get("SKYFLOW_STATSD_HOST")
    return (host, int(os.environ.get("SKYFLOW_STATSD_PORT", "9125"))) if host else None


def format_metric(name: str, value: float, kind: str, tags: dict[str, object] | None = None) -> str:
    line = f"skyflow.{name}:{value:g}|{kind}"
    if tags:
        line += "|#" + ",".join(
            f"{k}:{str(v).replace(',', '_').replace('|', '_')}" for k, v in sorted(tags.items())
        )
    return line


def emit(name: str, value: float, kind: str = "g", tags: dict[str, object] | None = None) -> None:
    global _sock
    target = _target()
    if not target:
        return
    try:
        if _sock is None:
            _sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        _sock.sendto(format_metric(name, value, kind, tags).encode(), target)
    except OSError as exc:  # metrics must never break the pipeline
        log.debug("statsd send failed: %s", exc)


def gauge(name: str, value: float, **tags: object) -> None:
    emit(name, value, "g", tags)


def incr(name: str, value: float = 1, **tags: object) -> None:
    emit(name, value, "c", tags)


@contextmanager
def timed(name: str, **tags: object) -> Iterator[None]:
    start = time.perf_counter()
    status = "success"
    try:
        yield
    except Exception:
        status = "failed"
        raise
    finally:
        emit(name, (time.perf_counter() - start) * 1000, "ms", {**tags, "status": status})
