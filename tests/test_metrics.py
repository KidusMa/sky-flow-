"""StatsD metrics: line format and best-effort UDP emission."""

from __future__ import annotations

import socket

import pytest
from skyflow.utils import metrics


def test_format_metric_with_sanitised_tags():
    line = metrics.format_metric("rows_ingested", 42, "c", {"dataset": "a,b|c", "layer": "bronze"})
    assert line == "skyflow.rows_ingested:42|c|#dataset:a_b_c,layer:bronze"
    assert metrics.format_metric("lag", 1.5, "g") == "skyflow.lag:1.5|g"


def test_emit_is_a_noop_without_host(monkeypatch):
    monkeypatch.delenv("SKYFLOW_STATSD_HOST", raising=False)
    metrics.gauge("x", 1)  # must not raise or open sockets


def test_emit_sends_udp_and_timed_tags_status(monkeypatch):
    server = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    server.bind(("127.0.0.1", 0))
    server.settimeout(2)
    monkeypatch.setenv("SKYFLOW_STATSD_HOST", "127.0.0.1")
    monkeypatch.setenv("SKYFLOW_STATSD_PORT", str(server.getsockname()[1]))
    metrics.incr("rows_rejected", 3, dataset="flights")
    assert server.recv(1024).decode() == "skyflow.rows_rejected:3|c|#dataset:flights"
    with pytest.raises(RuntimeError), metrics.timed("dbt_duration", command="build"):
        raise RuntimeError("boom")
    line = server.recv(1024).decode()
    assert line.startswith("skyflow.dbt_duration:") and line.endswith("|ms|#command:build,status:failed")
    server.close()
