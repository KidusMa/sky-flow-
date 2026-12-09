"""Kafka streaming: budget-aware polling, producer/consumer logic with fakes, optional real broker."""

from __future__ import annotations

import json
import os
import uuid

import pandas as pd
import pytest
from skyflow.ingestion.opensky import states_to_frame
from skyflow.streaming import opensky_stream as st

from .conftest import fixture_json


def test_poll_interval_respects_credit_budget(settings):
    settings["sources"]["opensky"]["daily_credit_budget"] = 400
    settings["streaming"]["credits_per_call"] = 4
    settings["streaming"]["min_poll_seconds"] = 10
    assert st.poll_interval(settings) == pytest.approx(864.0)  # 100 calls/day
    settings["sources"]["opensky"]["daily_credit_budget"] = 10_000_000
    assert st.poll_interval(settings) == 10  # never faster than OpenSky's resolution


class FakeProducer:
    def __init__(self):
        self.sent = []

    def produce(self, topic, key, value):
        self.sent.append((topic, key, value))

    def poll(self, _):
        return 0

    def flush(self, _=None):
        return 0


def test_producer_keys_messages_by_aircraft(settings):
    frame = states_to_frame(fixture_json("opensky_states.json"))
    producer = FakeProducer()
    n = st.run_producer(
        settings, producer=producer, fetch=lambda: (1764720000, frame), max_polls=2, sleep=lambda _: None
    )
    assert n == 2 * len(frame) == len(producer.sent)
    topic, key, value = producer.sent[0]
    assert topic == settings["streaming"]["topic"]
    payload = json.loads(value)
    assert key.decode() == payload["icao24"] and payload["snapshot_time"] == 1764720000


class FakeMsg:
    def __init__(self, value):
        self._v = value

    def value(self):
        return self._v

    def error(self):
        return None


class FakeConsumer:
    def __init__(self, values):
        self.queue = [FakeMsg(v) for v in values]
        self.commits = 0
        self.closed = False

    def subscribe(self, topics):
        self.topics = topics

    def poll(self, _timeout):
        return self.queue.pop(0) if self.queue else None

    def commit(self, asynchronous=True):
        self.commits += 1

    def close(self):
        self.closed = True


def test_consumer_writes_bronze_then_commits(settings, lake):
    frame = states_to_frame(fixture_json("opensky_states.json"))
    values = [v for _, v in st.state_messages(1764720000, frame)]
    consumer = FakeConsumer(values)
    written = st.run_consumer(settings, consumer=consumer, lake=lake, idle_timeout=0)
    assert written == len(values)
    assert consumer.commits == 1 and consumer.closed
    bronze = lake.read("bronze", "flight_states")
    assert len(bronze) == len(values)
    assert bronze["_source"].iloc[0] == f"kafka://{settings['streaming']['topic']}"
    assert set(st.COLUMNS) <= set(bronze.columns)


def test_messages_to_frame_fills_missing_columns():
    df = st.messages_to_frame([json.dumps({"icao24": "abc123", "snapshot_time": 1}).encode()])
    assert list(df.columns) == st.COLUMNS
    assert pd.isna(df.loc[0, "callsign"])


@pytest.mark.kafka
@pytest.mark.skipif(not os.environ.get("SKYFLOW_TEST_KAFKA"), reason="set SKYFLOW_TEST_KAFKA=host:port")
def test_round_trip_through_real_kafka(settings, lake, monkeypatch):
    pytest.importorskip("confluent_kafka")
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", os.environ["SKYFLOW_TEST_KAFKA"])
    settings["streaming"]["topic"] = f"skyflow.test.{uuid.uuid4().hex[:8]}"
    settings["streaming"]["consumer_group"] = f"skyflow-test-{uuid.uuid4().hex[:8]}"
    frame = states_to_frame(fixture_json("opensky_states.json"))
    sent = st.run_producer(settings, fetch=lambda: (1764720000, frame), max_polls=1, sleep=lambda _: None)
    written = st.run_consumer(settings, lake=lake, idle_timeout=15)
    assert written == sent == len(frame)
