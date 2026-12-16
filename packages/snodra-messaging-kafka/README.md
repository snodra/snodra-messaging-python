<p align="center">
  <img alt="Snodra Messaging for Python mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-kafka</h1>

<p align="center">
  The Apache Kafka event store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pypi.org/project/snodra-messaging-kafka/"><img alt="PyPI" src="https://img.shields.io/pypi/v/snodra-messaging-kafka"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/kafka-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The Apache Kafka event store for the Snodra messaging suite: publishers append a service's events to the shared topic
and every processor reads them in a consumer group of its own.

## Install

```sh
pip install 'snodra-messaging-kafka~=0.21.0'
```

It needs Python 3.12 or later and depends on `snodra-messaging` of the same version and `aiokafka`. The core library
never imports a Kafka client; this add-on is where it lives.

## Usage

```python
import snodra
from snodra_kafka import KafkaConfig, KafkaEventStore


async def serve(store: snodra.MessageStore) -> None:
    settings = snodra.Settings.from_env(service_name="orders-service")
    events = KafkaEventStore(KafkaConfig.from_env())
    try:
        # The message store keeps the outbox, the processed-event markers and the dead letters;
        # the event store is the Kafka log the relay publishes to and the processors read.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await events.close()
```

### Settings

`KafkaConfig()` defaults to the bootstrap servers `kafka:19092`; `KafkaConfig.from_env()` reads
`SNODRA_KAFKA_BOOTSTRAP` and falls back to that default. `client_id`, `request_timeout_ms`, `session_timeout_ms`,
`max_poll_records`, `status_refresh` and `admin_timeout` are the add-on's own bounds.

### Guarantees

The events source is a topic (`snodra.events` by default), a segment is the partition number in decimal and a position
is the offset in decimal. The record key is the event key, the value the JSON payload, every event header a record
header with the same name, looked up by name and never by place. A keyed record is partitioned the way the Java
client's default partitioner does it (murmur2 of the key's UTF-8 bytes, masked positive, modulo the partitions), so one
key from any Snodra publisher lands on one partition and keeps its order there.

A subscription joins the consumer group named after `<service>.<processor>` on the classic group protocol with the
`range` assignor, so it shares a group with every other official add-on. Committed offsets are written explicitly and
are the next offset to read; a new group starts at the earliest offset. The add-on declares `replay`, `lag` and
`native-dead-letter`; it has no event browser and declares no `browse`. Dead letters of the `event-store` mode go to
`<source>.dlt`.

### Limits

The add-on creates no topic: the infrastructure does, and the broker must keep `auto.create.topics.enable=false` (the
add-on's tests pin it off). With auto-creation on, the broker would create a missing topic on the first publish or
subscription. A name no Kafka topic can have, a record too large for the broker or a refused authorization is rejected
for good; a missing topic and any other failure (a missing topic may appear later) is retried by the outbox relay.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; the library's
pages: <https://snodra.damoreira.com/docs/messaging/python/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-python/blob/main/SPEC-GAPS.md) records what this library does.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start an Apache Kafka broker through Testcontainers (pinned by digest) and run the event-store conformance
kit against it. Docker is required:

```sh
uv run pytest -q packages/snodra-messaging-kafka/tests
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
