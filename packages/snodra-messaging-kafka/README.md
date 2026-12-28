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
pip install 'snodra-messaging-kafka~=0.23.2'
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

`KafkaConfig.from_env()` reads the variables every Snodra library shares
([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on)):

- `SNODRA_KAFKA_BOOTSTRAP_SERVERS` (default `broker:19092`);
- `SNODRA_KAFKA_ADMIN_TIMEOUT_MS` (10 s), `SNODRA_KAFKA_STATUS_REFRESH_MS` (1 s), each also in its unit form
  (`SNODRA_KAFKA_ADMIN_TIMEOUT=20s`), and `SNODRA_KAFKA_MAX_POLL_RECORDS` (100);
- the security of the service's own cluster: `SNODRA_KAFKA_SECURITY_PROTOCOL`, `SNODRA_KAFKA_SASL_MECHANISM`,
  `SNODRA_KAFKA_SASL_USERNAME`, `SNODRA_KAFKA_SASL_PASSWORD` or `SNODRA_KAFKA_SASL_PASSWORD_FILE`, and the PEM files
  `SNODRA_KAFKA_TLS_CA_FILE`, `SNODRA_KAFKA_TLS_CLIENT_CERT_FILE` and `SNODRA_KAFKA_TLS_CLIENT_KEY_FILE`, mapped onto
  aiokafka's `security_protocol`, `sasl_*` and one `ssl_context`. They have no defaults; an incomplete pair (a user
  without a password or a mechanism, a certificate without its key) is refused.

The same fields can be set in code (`KafkaConfig(security_protocol="SASL_SSL", ...)`). `client_options` passes any
other aiokafka keyword argument to the clients that take it; one that a shared setting covers, set both ways, is
refused naming both. `client_id`, `request_timeout_ms` and `session_timeout_ms` are this add-on's own options. The old
`SNODRA_KAFKA_BOOTSTRAP` is refused, naming its replacement.

### Guarantees

The events source is a topic (`snodra.events` by default), a segment is the partition number in decimal and a position
is the offset in decimal. The record key is the event key, the value the JSON payload, every event header a record
header with the same name, looked up by name and never by place. A keyed record is partitioned the way the Java
client's default partitioner does it (murmur2 of the key's UTF-8 bytes, masked positive, modulo the partitions), so one
key from any Snodra publisher lands on one partition and keeps its order there.

A subscription joins the consumer group named after `<service>.<processor>` on the classic group protocol with the
`range` assignor, so it shares a group with every other official add-on. Committed offsets are written explicitly and
are the next offset to read; a new group starts at the earliest offset. The add-on declares `replay`, `browse`, `lag`
and `native-dead-letter`: it has no event browser and still declares `browse`, as the Kotlin library's capability set
does, for a topic another program can read. Dead letters of the `event-store` mode go to
`<source>.dlt`.

### Limits

The add-on creates no topic: the infrastructure does, and the broker must keep `auto.create.topics.enable=false` (the
add-on's tests pin it off). With auto-creation on, the broker would create a missing topic on the first publish or
subscription. A name no Kafka topic can have, a record too large for the broker or a refused authorization is rejected
for good; a missing topic and any other failure (a missing topic may appear later) is retried by the outbox relay.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/kafka-event-store/>; the library's
pages: <https://snodra.damoreira.com/docs/messaging/python/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start an Apache Kafka broker through Testcontainers (pinned by digest) and run the event-store conformance
kit against it. Docker is required:

```sh
uv run pytest -q packages/snodra-messaging-kafka/tests
```

`SNODRA_KAFKA_TEST_FLAVOUR=redpanda` runs them against Redpanda instead (`apache`, the default, is Apache Kafka), and
`SNODRA_KAFKA_TEST_IMAGE` replaces the flavour's pinned image. Without Docker the tests skip, unless a flavour is
named: then a broker that does not start fails them. The `kafka-compat` workflow runs them against both on
every push to `main` and weekly; the results: <https://snodra.damoreira.com/docs/add-ons/kafka-compatible-brokers/>.

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
