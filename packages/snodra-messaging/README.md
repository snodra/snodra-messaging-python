<p align="center">
  <img alt="Snodra Messaging for Python mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging</h1>

<p align="center">
  Commands, queries, events, streams, scatter-gathers, subscriptions, sagas and idempotent external calls for asyncio
  services, routed by Snodra Server.
</p>

<p align="center">
  <a href="https://pypi.org/project/snodra-messaging/"><img alt="PyPI" src="https://img.shields.io/pypi/v/snodra-messaging"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/python/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The core of the Python library, imported as `snodra`: you write async functions, the library keeps the hub streams,
permits, retries and timeouts, with the same wire protocol as services written with any Snodra library.

- **Every query mode**: commands and point queries, scatter-gather, streaming and subscription, with deadlines,
  retries and routing keys. A command or a query that is not shared, of a type the service handles itself, is answered
  in-process by its own handler, without the hub; `Settings(always_route_through_hub=True)`
  (`SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB`) sends it through the hub like any other request.
- **Message contracts**: each handled and consumed type declares its version and a JSON Schema generated from the
  dataclass, so Snodra Server's schema catalogue lists it.
- **Events through the outbox**, event processors with status and control, dead letters, sagas with deadlines and
  idempotent external calls, on the event store and the message store the service is built with.
- **Testing helpers** in `snodra.testing`: `InMemory` runs a service without a hub, a broker or a database,
  `InProcessHub` serves a hub of its own for two or more services, and `SagaFixture` drives one saga.
- **Checked by tests anyone can run**: the conformance runner's checks, and the event-store and message-store kits
  every add-on passes.

## Install

```sh
pip install 'snodra-messaging~=0.21.0'
```

It needs Python 3.12 or later and depends only on `grpcio`, `protobuf` and `cryptography`. The event stores, the
message stores and OpenTelemetry are separate packages of the same version:
[the add-ons](https://github.com/snodra/snodra-messaging-python#add-ons).

## A message type

```python
# Messages are dataclasses (or Pydantic models). The wire name is declared once, on the class.
@dataclass
class Item:
    sku: str
    quantity: int


@snodra.message_type("orders.PlaceOrder")
@dataclass
class PlaceOrder:
    order_id: str  # "orderId" on the wire
    items: list[Item]
```

A message is a dataclass with `@snodra.message_type("...")`; its payload is JSON by default (see `snodra.Codec`).
`version=` names the version of its contract (1 by default), and the library generates its JSON Schema from the
dataclass; `schema=` and `response_schema=` replace a generated document with a checked-in one, and a type it cannot
describe raises `snodra.InvalidContract` before the app connects.

## A handler

```python
@app.command_handler
async def place_order(cmd: PlaceOrder) -> OrderReceipt:
    # A request sent while a request is handled carries its correlation id, the caller's token and the trace on.
    stock = await app.queries.send(CheckStock(items=cmd.items), Stock)
    if not stock.available:
        raise snodra.HandlerError("out of stock", details={"orderId": cmd.order_id})
    return OrderReceipt(order_id=cmd.order_id, total=42)
```

A handler's return annotation is its response in the contract its `Register` declares to the hub (`-> None` for no
content, `AsyncIterator[Item]` for a stream handler); a handler without one is refused when it is registered. A guard
checks the caller first: `@app.query_handler(guard=snodra.role("orders-user"))`. `snodra.Settings.from_env()` reads
the `SNODRA_*` variables, and keyword arguments win over the environment. The shared reader is public as `snodra.env`
for a third-party add-on.

### Two services and a hub in one test

`snodra.testing.InProcessHub` serves a hub of its own on a free loopback port, for a test of two or more services
together over their real gRPC streams: commands, point and scatter-gather queries, streams and subscriptions route
between the apps, `registered()` lists the connected instances, and `control()` sends a processor control to one of
them. It routes by the exact message contract (the type and both version headers) and refuses a type another service
owns.

```python
from dataclasses import dataclass

from snodra import App, Settings, message_type
from snodra.testing import InProcessHub


@message_type("orders.Note")
@dataclass
class Note:
    text: str


async def test_a_note_reaches_the_other_service() -> None:
    async with InProcessHub() as hub:
        service = App(Settings(service_name="audit", hub_address=(hub.address,)))
        caller = App(Settings(service_name="api", hub_address=(hub.address,)))

        @service.query_handler
        async def echo(note: Note) -> Note:
            return note

        async with service, caller:
            await caller.ready(5)
            assert await caller.queries.send(Note("hello"), Note) == Note("hello")
            assert hub.registered() == sorted([caller.instance_id, service.instance_id])
```

It is a test helper, not the server: no permit queue, routing-key affinity, heartbeat eviction, stream or subscription
duration, byte caps, access control or topology discovery, and no `without_catalogue` mode (the catalogue is always on,
so a contract-less `Register` needs the scripted hub of the library's own suite).

## An event

An event is a message type too. Build the service with one event store and one message store, publish inside the
transaction that holds the service's own writes, and handle it in the processor that owns the subscription:

```python
@snodra.message_type("orders.OrderPlaced")
@dataclass
class OrderPlaced:
    order_id: str
    total: int


@app.event_handler(processing_group="orders")
async def on_order_placed(event: OrderPlaced) -> None:
    await project_order(event)


async with store.transaction():
    await app.events.publish(OrderPlaced(order_id=cmd.order_id, total=cmd.total), key=cmd.order_id)
```

The relay publishes what the outbox holds, at least once; a redelivered event finds its `processor:orders:<eventId>`
marker and is skipped. A handler without `processing_group=` runs in `default`. Dead letters and the pause are worked
from code as from the hub's dashboard (`app.dead_letters`, `app.processor_control.pause`), and parked saga events from code only
(`app.saga_failures`).

### An event handler in a test

`snodra.testing.InMemory` runs a whole service without a hub, a broker or a database: it publishes events into the
service, reads what it published and what its processors parked, and waits for processed-event markers.

```python
from dataclasses import dataclass

from snodra import App, message_type
from snodra.testing import InMemory


@message_type("orders.Note")
@dataclass
class Note:
    text: str


async def test_a_note_is_handled() -> None:
    def register(app: App) -> None:
        @app.event_handler
        async def on_note(note: Note) -> None:
            pass

    async with InMemory("audit", register=register) as memory:
        event_id = await memory.publish(Note("hello"))
        await memory.await_processed(event_id)
```

`snodra.testing.SagaFixture` drives one saga class with events, command failures and time on the in-memory stores.
`InMemory`, `InProcessHub` and `SagaFixture` need nothing beyond the standard library and `snodra`.

## Documentation

Quick start, configuration, API and testing: <https://snodra.damoreira.com/docs/messaging/python/>. The hub must be
Snodra Server 0.8 or later. A complete service is
[`examples/quickstart`](https://github.com/snodra/snodra-messaging-python/tree/main/examples/quickstart), and
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-python/blob/main/SPEC-GAPS.md) records what the library does
where the specification is silent.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
