# Streaming: OpenSky → Kafka → bronze

Compose profile `streaming` adds a single-node Kafka (KRaft, no ZooKeeper) and two long-running
services built from the SkyFlow image:

```bash
docker compose --profile streaming up -d
```

| Service | Command | What it does |
|---|---|---|
| `kafka` | `apache/kafka:4.4.0` | Broker; `kafka:9092` inside compose, `localhost:29092` from the host |
| `stream-producer` | `skyflow stream produce` | Polls `/states/all` and publishes one message per aircraft |
| `stream-consumer` | `skyflow stream consume` | Micro-batches messages into `bronze/flight_states` |

## Design

- **Topic** `skyflow.opensky.states.v1`, keyed by `icao24`, so each aircraft's positions stay in
  order within a partition. Values are JSON, one state vector each, plus `snapshot_time`.
- **Rate limits.** The producer never polls faster than OpenSky allows *and* never spends more than
  the daily credit budget: `interval = max(min_poll_seconds, 86400 / (daily_credit_budget / credits_per_call))`.
  Anonymous access (400 credits, 4 per global call) gives one poll every 14.4 minutes; an account
  (4,000 credits) gives one every 86 seconds. A 429 makes it sleep for `Retry-After`.
- **Idempotent producer** (`enable.idempotence`, zstd compression).
- **At-least-once consumer.** Offsets are committed only *after* the batch is written to bronze. A
  crash between write and commit replays that batch, and silver removes duplicates on
  `(icao24, snapshot_ts)`.
- Batches are flushed every `flush_seconds` (60) or `flush_max_messages` (20,000).
- Bronze rows carry `_source = kafka://skyflow.opensky.states.v1`, so streamed and polled data can
  be told apart.

## Avoiding double ingestion

When the stream is the source of state vectors, set in `configs/settings.yaml` (or with
`SKYFLOW__STREAMING__STATES_VIA_STREAM=true`):

```yaml
streaming:
  states_via_stream: true
```

DAG 2 then skips its own `/states/all` call and only fetches `/flights/all`, which keeps the
credit budget for the stream.

## Tests

The unit tests use fake producers and consumers. A real round trip runs when a broker is available:

```bash
SKYFLOW_TEST_KAFKA=localhost:29092 pytest tests/test_streaming.py -m kafka
```
