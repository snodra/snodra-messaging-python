<p align="center">
  <img alt="Snodra Messaging for Python mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-rabbitmq</h1>

<p align="center">
  The RabbitMQ Streams event store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pypi.org/project/snodra-messaging-rabbitmq/"><img alt="PyPI" src="https://img.shields.io/pypi/v/snodra-messaging-rabbitmq"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The RabbitMQ Streams event store for the Snodra messaging suite: publishers append a service's events to a super stream
and every processor reads them as a single active consumer of its own name, on the layout the published
[RabbitMQ Streams wire rules](https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#rabbitmq-streams-wire-rules)
fix.

## Install

```sh
pip install 'snodra-messaging-rabbitmq~=0.21.0'
```

It needs Python 3.12 or later and depends on `snodra-messaging` of the same version and `rstream`. The core library
never imports a stream client; this add-on is where it lives.

## Usage

```python
import snodra
from snodra_rabbitmq import RabbitMQConfig, RabbitMQEventStore


async def serve(store: snodra.MessageStore) -> None:
    settings = snodra.Settings.from_env(service_name="orders-service")
    events = RabbitMQEventStore(RabbitMQConfig.from_env())
    try:
        # The message store keeps the outbox, the processed-event markers and the dead letters;
        # the event store is the super stream the relay publishes to and the processors read.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await events.close()
```

### Settings

`RabbitMQConfig()` defaults to the host `rabbitmq`, port 5552 (5551 with TLS), vhost `/`, user and password `guest`.
`RabbitMQConfig.from_env()` reads every `SNODRA_RABBITMQ_*` variable the official libraries share
([configuration](https://snodra.damoreira.com/docs/library-authors/configuration/#rabbitmq-streams-add-on)): the hosts,
port, vhost, credentials and their files, TLS and its CA, the load balancer, the offset store, the confirm timeout
(30 s), the request timeout (10 s), the status refresh (5 s), and the management API with its timeout (5 s). A
duration takes its `_MS` name or its unit form (`SNODRA_RABBITMQ_STATUS_REFRESH=5s`), never both; a boolean takes
`true`/`false`, `on`/`off`, `yes`/`no` or `1`/`0`; a blank variable is unset. `frame_max` and `heartbeat` are this
add-on's own code options.

### The streams are the infrastructure's

The library creates no stream. The infrastructure creates a super stream for the events source and, for the
dead-letter mode `event-store`, a plain stream for `<source>.dlt`:

```sh
rabbitmq-streams add_super_stream snodra.events --partitions 6
rabbitmqadmin declare queue --name snodra.events.dlt --type stream --durable true
```

A missing stream fails publishes (the relay retries) and subscriptions (they retry after a backoff).

### Guarantees

The events source is a super stream; a segment is the partition stream's suffix (`3` for `snodra.events-3`), `0` for a
plain stream, and a position is the offset in decimal. An event is one AMQP 1.0 message: the JSON payload as its one
data section, the event id as the message id, the key as the `x-routing-key` annotation, every header an application
property. A keyed event goes to the partition of murmur3 x86_32 of its UTF-8 key (seed 104729, unsigned, modulo the
partitions), so one key from any Snodra publisher lands on one partition and keeps its order there. The stored offset
is the next one to read.

A subscription is the consumer name `<service>.<processor>` on every partition with `single-active-consumer=true` and
a random `snodra-member` per instance, so the broker spreads the partitions and the management API can tell the
instances apart. The add-on declares `lag` and `native-dead-letter` always; with `management_url` it also declares
`replay`, and only then does `admin()` exist. It has no event browser and declares no `browse`.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/rabbitmq-streams-event-store/>; the
library's pages: <https://snodra.damoreira.com/docs/messaging/python/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-python/blob/main/SPEC-GAPS.md) records what this library
does; [CLIENT-SPIKE.md](https://github.com/snodra/snodra-messaging-python/blob/main/packages/snodra-messaging-rabbitmq/CLIENT-SPIKE.md)
records why the add-on drives `rstream`'s low-level client.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start RabbitMQ 4.4 with the stream and management plugins through Testcontainers (pinned by digest) and run
the event-store conformance kit against it. Docker is required:

```sh
uv run pytest -q packages/snodra-messaging-rabbitmq/tests
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
