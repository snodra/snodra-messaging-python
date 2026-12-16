"""What a ``Register`` declares: one contract per handled command or query type and one per consumed event type, none
on an empty ``Register``, and the refusals that follow.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (The contract of a handled type, Event contracts,
Empty registrations, Refusals).
"""

import asyncio
import json
import time
from collections.abc import AsyncGenerator, AsyncIterator
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import grpc
import pytest
from fakehub import FakeHub, ack, forward
from helpers import SCALED, eventually, new_app, start_app
from snodra import (
    App,
    InvalidContract,
    MemoryEventStore,
    MemoryStore,
    SagaCommandFailed,
    SagaContext,
    message_type,
    saga_command_failed,
    saga_event,
    saga_start,
)
from snodra._hubpb import hub_pb2
from snodra._schema import canonical, schema_of

COMMAND = hub_pb2.CONTRACT_KIND_COMMAND
QUERY = hub_pb2.CONTRACT_KIND_QUERY


@message_type("ct.PlaceOrder", version=2)
@dataclass
class PlaceOrder:
    order_id: str
    quantity: int


@message_type("ct.OrderPlaced")
@dataclass
class OrderPlaced:
    order_id: str


@message_type("ct.Cancel")
@dataclass
class Cancel:
    order_id: str


@message_type("ct.GetOrder")
@dataclass
class GetOrder:
    order_id: str


@message_type("ct.Order", version=3)
@dataclass
class Order:
    total: int


@message_type("ct.Prices")
@dataclass
class Prices:
    sku: str


@dataclass
class Price:
    amount: int


@message_type("ct.Watch")
@dataclass
class Watch:
    account: int


@message_type("ct.WatchAll")
@dataclass
class WatchAll:
    region: str


@message_type("ct.Balance", version=6)
@dataclass
class Balance:
    value: int


@dataclass
class Change:
    account: int
    delta: int


@message_type("ct.Export", version=5)
@dataclass
class Export:
    count: int


@message_type("ct.Row", version=4)
@dataclass
class Row:
    n: int


@message_type("ct.Rows")
@dataclass
class Rows:
    count: int


@message_type("ct.Shipped")
@dataclass
class Shipped:
    order_id: str


@message_type("ct.Paid", version=2)
@dataclass
class Paid:
    order_id: str
    amount: int


@message_type("ct.SagaStarted", version=7)
@dataclass
class SagaStarted:
    order_id: str


@message_type("ct.Tick", version=1)
@dataclass
class TickOne:
    at: str


@message_type("ct.Tick", version=2)
@dataclass
class TickTwo:
    at: str


@message_type("ct.Tick", version=1)
@dataclass
class TickWider:
    at: str
    zone: str


@message_type("ct.Tick", version=1)
@dataclass
class TickSame:
    at: str


@message_type("ct.Loop")
@dataclass
class Loop:
    next: "Loop | None"


def _register(app: App) -> None:
    """Every kind of handler an app serves: 7 types."""

    @app.command_handler
    async def place(command: PlaceOrder) -> OrderPlaced:
        return OrderPlaced(command.order_id)

    @app.command_handler
    async def cancel(command: Cancel) -> None:
        return None

    @app.query_handler
    async def get(query: GetOrder) -> Order:
        return Order(1)

    @app.query_handler(shared=True)
    async def prices(query: Prices) -> list[Price]:
        return []

    @app.streaming_query_handler
    async def export(query: Export) -> AsyncIterator[Row]:
        yield Row(1)

    @app.subscription_query_handler(update=Change)
    async def watch(query: Watch) -> Balance:
        return Balance(1)

    @app.subscription_query_handler(update=Change, shared=True)
    async def watch_all(query: WatchAll) -> Balance:
        return Balance(1)


def _events(app: App) -> None:
    @app.event_handler
    async def shipped(event: Shipped) -> None: ...

    @app.event_handler
    async def paid(event: Paid) -> None: ...

    @app.event_handler(processing_group="audit")
    async def audited(event: Paid) -> None: ...


class PaymentSaga:
    @saga_start("order_id")
    async def started(self, event: SagaStarted, ctx: SagaContext) -> None: ...

    @saga_event("order_id", end=True)
    async def paid(self, event: Paid, ctx: SagaContext) -> None: ...


def _app(hub: FakeHub, **settings: Any) -> App:
    return new_app(hub, store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False, **settings)


async def _first_register(hub: FakeHub) -> hub_pb2.Register:
    s = await hub.next_stream()
    return await s.recv_register()


def _contract(register: hub_pb2.Register, type_: str) -> hub_pb2.MessageContract:
    (found,) = [c for c in register.contracts if c.type == type_]
    return found


def _title(schema: bytes) -> object:
    return json.loads(schema)["title"]


def _text(document: bytes) -> str:
    return canonical(document.decode())


# One contract per handled type.


async def test_register_carries_one_contract_per_handled_type_with_matching_flags(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    await app.start()
    register = await _first_register(hub)

    assert [c.type for c in register.contracts] == [
        "ct.Cancel",
        "ct.Export",
        "ct.GetOrder",
        "ct.PlaceOrder",
        "ct.Prices",
        "ct.Watch",
        "ct.WatchAll",
    ], "one contract per handled type, sorted"
    assert list(register.command_types) == ["ct.Cancel", "ct.PlaceOrder"]

    place = _contract(register, "ct.PlaceOrder")
    assert place.kind == COMMAND
    assert not place.shared
    assert not place.subscription
    assert (place.payload_version, place.response_version) == (2, 1), (
        "the reply type has a name and the default version"
    )
    assert _text(place.payload_schema) == schema_of(PlaceOrder, "ct.PlaceOrder")
    assert _text(place.response_schema) == schema_of(OrderPlaced, "ct.OrderPlaced")
    assert _title(place.response_schema) == "ct.OrderPlaced"
    assert not place.schema_override

    cancel = _contract(register, "ct.Cancel")
    assert cancel.kind == COMMAND
    assert (cancel.payload_version, cancel.response_version) == (1, 1)
    assert _title(cancel.response_schema) == "ct.Cancel.Response", "a reply with no content is titled by its request"
    assert json.loads(cancel.response_schema)["type"] == "object"

    get = _contract(register, "ct.GetOrder")
    assert get.kind == QUERY
    assert not get.shared
    assert not get.subscription
    assert get.response_version == 3

    export = _contract(register, "ct.Export")
    assert export.kind == QUERY
    assert (export.payload_version, export.response_version) == (5, 4), "a stream's response is its item type"
    assert _title(export.response_schema) == "ct.Row"
    assert not export.shared
    assert not export.subscription

    assert list(register.event_contracts) == []


async def test_a_shared_query_and_a_subscription_query_carry_their_flags(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    await app.start()
    register = await _first_register(hub)

    prices = _contract(register, "ct.Prices")
    assert prices.shared
    assert not prices.subscription
    assert prices.kind == QUERY
    assert json.loads(prices.response_schema)["type"] == "array"
    assert _title(prices.response_schema) == "ct.Prices.Response", "a list reply is titled by its request"
    assert list(register.shared_query_types) == ["ct.Prices", "ct.WatchAll"]

    watch = _contract(register, "ct.Watch")
    assert watch.subscription
    assert not watch.shared
    assert watch.kind == QUERY
    assert watch.response_version == 6, "the version of the initial type"
    response = json.loads(watch.response_schema)
    assert response["title"] == "ct.Watch.Response"
    assert set(response["$defs"]) == {"initial", "update"}

    both = _contract(register, "ct.WatchAll")
    assert both.shared
    assert both.subscription
    assert list(register.subscription_query_types) == ["ct.Watch", "ct.WatchAll"]


async def test_the_flags_equal_the_lists_for_every_contract(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    await app.start()
    register = await _first_register(hub)
    shared, subscriptions = set(register.shared_query_types), set(register.subscription_query_types)
    commands = set(register.command_types)
    for c in register.contracts:
        assert c.shared == (c.type in shared), c.type
        assert c.subscription == (c.type in subscriptions), c.type
        assert (c.kind == COMMAND) == (c.type in commands), c.type


async def test_the_override_flag_is_either_documents(hub: FakeHub) -> None:
    @message_type("ct.OverPayload", schema={"type": "object", "title": "mine"})
    @dataclass
    class OverPayload:
        a: int

    @message_type("ct.OverResponse", response_schema={"type": "object", "title": "answer"})
    @dataclass
    class OverResponse:
        a: int

    @message_type("ct.Plain")
    @dataclass
    class Plain:
        a: int

    app = _app(hub)

    @app.command_handler
    async def over_payload(command: OverPayload) -> None: ...

    @app.query_handler
    async def over_response(query: OverResponse) -> list[int]:
        return []

    @app.command_handler
    async def plain(command: Plain) -> None: ...

    await app.start()
    register = await _first_register(hub)
    assert _contract(register, "ct.OverPayload").schema_override
    assert _contract(register, "ct.OverPayload").payload_schema == b'{"type":"object","title":"mine"}'
    assert _contract(register, "ct.OverResponse").schema_override
    assert _contract(register, "ct.OverResponse").response_schema == b'{"type":"object","title":"answer"}'
    assert not _contract(register, "ct.Plain").schema_override


async def test_an_app_without_handlers_declares_no_contract(hub: FakeHub) -> None:
    app = _app(hub)
    await app.start()
    register = await _first_register(hub)
    assert list(register.contracts) == []
    assert list(register.event_contracts) == []


# The response type of a handler.


async def test_a_stream_handler_may_be_annotated_with_an_async_generator(hub: FakeHub) -> None:
    app = _app(hub)

    @app.streaming_query_handler
    async def rows(query: Rows) -> AsyncGenerator[Row, None]:
        yield Row(1)

    await app.start()
    register = await _first_register(hub)
    rows_contract = _contract(register, "ct.Rows")
    assert (rows_contract.response_version, _title(rows_contract.response_schema)) == (4, "ct.Row")


async def test_a_handler_without_a_return_annotation_is_a_registration_error_naming_it(hub: FakeHub) -> None:
    app = _app(hub)

    async def place(command: PlaceOrder):  # type: ignore[no-untyped-def]
        return None

    with pytest.raises(TypeError, match=r"handler .*place.*no return annotation.*-> None"):
        app.command_handler(place)

    async def rows(query: Rows):  # type: ignore[no-untyped-def]
        yield Row(1)

    with pytest.raises(TypeError, match=r"handler .*rows.*no return annotation"):
        app.streaming_query_handler(rows)

    async def watch(query: Watch):  # type: ignore[no-untyped-def]
        return Balance(1)

    with pytest.raises(TypeError, match=r"handler .*watch.*no return annotation"):
        app.subscription_query_handler(update=Change)(watch)


async def test_a_stream_handler_annotated_with_something_else_fails_the_start_naming_it(hub: FakeHub) -> None:
    app = _app(hub)

    async def rows(query: Rows) -> Row:  # type: ignore[misc]
        yield Row(1)

    app.streaming_query_handler(rows)  # type: ignore[type-var]
    with pytest.raises(InvalidContract, match=r"rows.*AsyncIterator\[Item\]"):
        await app.start()
    await hub.no_stream_within(0.3)


# Event contracts.


async def test_consumed_events_and_saga_events_carry_event_contracts(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    _events(app)
    app.saga("ct.PaymentSaga")(PaymentSaga)
    await app.start()
    register = await _first_register(hub)

    events = list(register.event_contracts)
    assert [(e.type, e.payload_version) for e in events] == [
        ("ct.Paid", 2),
        ("ct.SagaStarted", 7),
        ("ct.Shipped", 1),
    ], "once per type across the handlers of every processor and the sagas, sorted"
    paid = events[0]
    assert _text(paid.payload_schema) == schema_of(Paid, "ct.Paid")
    assert not paid.schema_override
    assert [(e.type, e.payload_version) for e in hub.event_contracts()] == [
        ("ct.Paid", 2),
        ("ct.SagaStarted", 7),
        ("ct.Shipped", 1),
    ]


async def test_a_saga_only_service_declares_the_events_of_its_sagas(hub: FakeHub) -> None:
    app = _app(hub)
    app.saga("ct.PaymentSaga")(PaymentSaga)
    await app.start()
    register = await _first_register(hub)
    assert [e.type for e in register.event_contracts] == ["ct.Paid", "ct.SagaStarted"]
    assert list(register.contracts) == []


class FailureSaga:
    @saga_start("order_id")
    async def started(self, event: SagaStarted, ctx: SagaContext) -> None: ...

    @saga_command_failed
    async def failed(self, event: SagaCommandFailed) -> None: ...


async def test_the_saga_failure_notice_is_local_and_never_declared_as_an_event_contract(hub: FakeHub) -> None:
    app = _app(hub)

    @app.event_handler
    async def notice(event: SagaCommandFailed) -> None: ...

    @app.event_handler(processing_group="mail")
    async def mail_notice(event: SagaCommandFailed) -> None: ...

    @app.event_handler
    async def shipped(event: Shipped) -> None: ...

    app.saga("ct.FailureSaga")(FailureSaga)
    await app.start()
    register = await _first_register(hub)
    assert [e.type for e in register.event_contracts] == ["ct.SagaStarted", "ct.Shipped"]


async def test_a_service_that_only_publishes_an_event_type_declares_nothing_for_it(hub: FakeHub) -> None:
    app = _app(hub)

    @app.command_handler
    async def place(command: PlaceOrder) -> None:
        await app.events.publish(Shipped(command.order_id))

    await app.start()
    register = await _first_register(hub)
    assert [c.type for c in register.contracts] == ["ct.PlaceOrder"]
    assert list(register.event_contracts) == []


async def test_two_handlers_of_one_event_type_with_different_versions_fail_start(hub: FakeHub) -> None:
    app = _app(hub)

    @app.event_handler
    async def tick_one(event: TickOne) -> None: ...

    @app.event_handler(processing_group="other")
    async def tick_two(event: TickTwo) -> None: ...

    with pytest.raises(InvalidContract) as e:
        await app.start()
    message = str(e.value)
    assert "'ct.Tick'" in message
    assert "tick_one" in message, "names both handlers"
    assert "tick_two" in message
    assert "different versions" in message
    await hub.no_stream_within(0.3)


async def test_two_handlers_of_one_event_type_with_different_schemas_fail_start(hub: FakeHub) -> None:
    app = _app(hub)

    @app.event_handler
    async def tick_one(event: TickOne) -> None: ...

    @app.event_handler
    async def tick_wider(event: TickWider) -> None: ...

    with pytest.raises(InvalidContract, match=r"'ct\.Tick'.*tick_one.*tick_wider.*different schemas"):
        await app.start()


async def test_a_saga_handler_and_a_processor_handler_that_disagree_fail_start_naming_both(hub: FakeHub) -> None:
    @message_type("ct.SagaStarted", version=1)
    @dataclass
    class StartedOne:
        order_id: str

    app = _app(hub)

    @app.event_handler
    async def started(event: StartedOne) -> None: ...

    app.saga("ct.PaymentSaga")(PaymentSaga)
    with pytest.raises(InvalidContract, match=r"'ct\.SagaStarted'.*started.*PaymentSaga\.started.*different versions"):
        await app.start()


async def test_two_handlers_of_one_event_type_that_agree_declare_it_once(hub: FakeHub) -> None:
    app = _app(hub)

    @app.event_handler
    async def tick_one(event: TickOne) -> None: ...

    @app.event_handler(processing_group="other")
    async def tick_same(event: TickSame) -> None: ...

    await app.start()
    register = await _first_register(hub)
    assert [(e.type, e.payload_version) for e in register.event_contracts] == [("ct.Tick", 1)]


async def test_an_event_override_is_sent_as_written_and_flagged(hub: FakeHub, tmp_path: Path) -> None:
    written = tmp_path / "custom.schema.json"
    written.write_bytes(b'{ "type" : "object",   "title": "mine" }')

    @message_type("ct.Custom", schema=written)
    @dataclass
    class Custom:
        a: int

    app = _app(hub)

    @app.event_handler
    async def custom(event: Custom) -> None: ...

    await app.start()
    register = await _first_register(hub)
    (event,) = register.event_contracts
    assert event.schema_override
    assert event.payload_schema == b'{ "type" : "object",   "title": "mine" }'


# Failing before anything connects.


async def test_an_invalid_contract_fails_the_start_before_any_hub_is_dialled(hub: FakeHub) -> None:
    app = _app(hub)

    @app.command_handler
    async def loop(command: Loop) -> None: ...

    with pytest.raises(InvalidContract) as e:
        await app.start()
    assert "ct.Loop" in str(e.value)
    assert "loop" in str(e.value)
    await hub.no_stream_within(0.3)
    assert hub.contracts() == []


async def test_an_oversized_override_fails_the_start_naming_the_type_not_the_hub(hub: FakeHub) -> None:
    huge = {"type": "object", "properties": {"p": {"description": "x" * (65 * 1024)}}}

    @message_type("ct.Huge", schema=huge)
    @dataclass
    class Huge:
        a: int

    app = _app(hub)

    @app.command_handler
    async def handle(command: Huge) -> None: ...

    with pytest.raises(InvalidContract, match=r"'ct\.Huge'.*over the limit"):
        await app.start()
    await hub.no_stream_within(0.3)


async def test_an_event_that_cannot_be_described_fails_the_start_naming_handler_and_type(hub: FakeHub) -> None:
    app = _app(hub)

    @app.event_handler
    async def looped(event: Loop) -> None: ...

    with pytest.raises(InvalidContract, match=r"Event handler .*looped.*ct\.Loop"):
        await app.start()
    await hub.no_stream_within(0.3)


# A response_schema belongs to a request type.


async def test_response_schema_on_a_reply_type_is_refused_at_start_naming_the_class(hub: FakeHub) -> None:
    @message_type("ct.Receipt", response_schema={"type": "object"})
    @dataclass
    class Receipt:
        order_id: str

    app = _app(hub)

    @app.command_handler
    async def place(command: PlaceOrder) -> Receipt:
        return Receipt(command.order_id)

    with pytest.raises(InvalidContract, match=r"'ct\.Receipt'.*Receipt.*response_schema.*not the request type"):
        await app.start()
    await hub.no_stream_within(0.3)


async def test_response_schema_on_an_event_is_refused_at_start_naming_the_class(hub: FakeHub) -> None:
    @message_type("ct.Fired", response_schema={"type": "object"})
    @dataclass
    class Fired:
        order_id: str

    app = _app(hub)

    @app.event_handler
    async def fired(event: Fired) -> None: ...

    with pytest.raises(InvalidContract, match=r"'ct\.Fired'.*response_schema.*event 'ct\.Fired'"):
        await app.start()


async def test_response_schema_on_a_class_a_reply_reaches_is_refused_naming_it(hub: FakeHub) -> None:
    @message_type("ct.Address", response_schema={"type": "object"})
    @dataclass
    class Address:
        street: str

    @dataclass
    class Shipment:
        address: Address
        extras: list[Address]

    app = _app(hub)

    @app.query_handler
    async def get(query: GetOrder) -> Shipment:
        return Shipment(Address("x"), [])

    with pytest.raises(InvalidContract, match=r"'ct\.Address'.*response_schema.*response of handler .*get"):
        await app.start()


async def test_response_schema_on_the_request_type_of_a_handler_is_accepted(hub: FakeHub) -> None:
    @message_type("ct.WithResponse", response_schema={"type": "object", "title": "answer"})
    @dataclass
    class WithResponse:
        a: int

    app = _app(hub)

    @app.query_handler
    async def handle(query: WithResponse) -> list[int]:
        return []

    @app.subscription_query_handler(update=Change)
    async def watch(query: Watch) -> Balance:
        return Balance(1)

    await app.start()
    register = await _first_register(hub)
    assert _contract(register, "ct.WithResponse").response_schema == b'{"type":"object","title":"answer"}'


# Empty and later registrations.


async def test_the_register_of_a_stop_carries_no_contracts_and_the_hub_has_none_live(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    _events(app)
    await app.start()
    s = await hub.next_stream()
    assert (await s.recv_register()).contracts
    await s.ack(ack("hub-1"))
    await app.ready(2.0)
    assert len(hub.contracts()) == 7
    assert len(hub.event_contracts()) == 2

    shutdown = asyncio.create_task(app.shutdown(5.0))
    empty = await s.recv_register()
    assert list(empty.command_types) == list(empty.query_types) == []
    assert (len(empty.contracts), len(empty.event_contracts)) == (0, 0)
    assert hub.contracts() == [], "an empty Register strips the contracts"
    assert hub.event_contracts() == []
    await shutdown


async def test_a_reconnect_carries_the_contracts_again(hub: FakeHub) -> None:
    app = _app(hub)
    _register(app)
    _events(app)
    await app.start()
    first = await hub.next_stream()
    await first.recv_register()
    await first.ack(ack("hub-1"))
    await app.ready(2.0)
    await first.close(grpc.StatusCode.UNAVAILABLE, "restart")
    assert hub.contracts() == []

    second = await hub.next_stream()
    register = await second.recv_register()
    assert (len(register.contracts), len(register.event_contracts)) == (7, 2)
    await second.ack(ack("hub-1"))
    await eventually(lambda: len(hub.contracts()) == 7)


async def test_a_second_stream_of_the_same_contracts_is_not_a_conflict(hub: FakeHub) -> None:
    first = _app(hub, instance_id="i-1")
    second = _app(hub, instance_id="i-2")
    for app in (first, second):
        _register(app)
        _events(app)
        await app.start()
    streams = [await hub.next_stream(), await hub.next_stream()]
    for s in streams:
        assert len((await s.recv_register()).contracts) == 7
        await s.ack(ack("hub-1"))
    await asyncio.gather(first.ready(2.0), second.ready(2.0))
    assert len(hub.contracts()) == 7


async def test_a_vanished_address_registers_no_contracts_and_a_revived_one_registers_them_again(
    hub: FakeHub, monkeypatch: pytest.MonkeyPatch
) -> None:
    port = int(hub.address.rsplit(":", 1)[1])
    answer = {"addresses": ["127.0.0.1"]}

    async def resolve(host: str, port_: int, **options: object) -> list[tuple[object, ...]]:
        return [(2, 1, 6, "", (address, port_)) for address in answer["addresses"]]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", resolve)
    release = asyncio.Event()
    app = new_app(
        [hub],
        store=MemoryStore(),
        event_store=MemoryEventStore(),
        outbox_enabled=False,
        hub_address=(f"dns:///hubs.test:{port}",),
        _timings=replace(SCALED, dns_refresh=0.05, dns_drain_limit=5.0),
    )
    _register(app)
    _events(app)

    @app.command_handler
    async def held(command: Rows) -> None:
        await release.wait()

    await app.start()
    s = await hub.next_stream()
    assert (await s.recv_register()).contracts
    await s.ack(ack("hub-1"))
    await eventually(lambda: app.hub_ids() == ["hub-1"])
    assert len(hub.contracts()) == 8
    await s.send(forward(hub_pb2.Request(id="r1", kind=hub_pb2.COMMAND, type="ct.Rows", payload=b'{"count":1}')))
    await eventually(lambda: not app._pool._idle(app._connections()[0]), 2.0)

    answer["addresses"] = ["127.0.0.9"]  # the busy stream drains: an empty Register
    drained = await s.recv_register()
    assert (len(drained.contracts), len(drained.event_contracts)) == (0, 0)
    assert hub.contracts() == []
    assert hub.event_contracts() == []

    answer["addresses"] = ["127.0.0.1"]  # and comes back within the drain window
    revived = await s.recv_register()
    assert (len(revived.contracts), len(revived.event_contracts)) == (8, 2)
    assert len(hub.contracts()) == 8
    assert len(hub.event_contracts()) == 2
    release.set()


# Refusals.


async def test_failed_precondition_is_a_refusal_with_at_most_one_register_in_a_second(hub: FakeHub) -> None:
    @message_type("ct.Clash")
    @dataclass
    class ClashOne:
        a: int

    @message_type("ct.Clash")
    @dataclass
    class ClashTwo:
        a: str

    holder = _app(hub, instance_id="i-1")

    @holder.command_handler
    async def one(command: ClashOne) -> None: ...

    await holder.start()
    held = await hub.next_stream()
    await held.recv_register()
    await held.ack(ack("hub-1"))
    await holder.ready(2.0)

    rival = new_app(hub, instance_id="i-2", reconnect_backoff=(0.5, 5.0))

    @rival.command_handler
    async def two(command: ClashTwo) -> None: ...

    await rival.start()
    refused = await hub.next_stream()
    await refused.recv_register()
    await eventually(lambda: rival.rejection is not None, 2.0)
    rejection = rival.rejection
    assert rejection is not None
    assert rejection.code == "FAILED_PRECONDITION"
    assert "ct.Clash" in rejection.message
    assert "a changed schema needs a new version" in rejection.message
    started = time.monotonic()
    await hub.no_stream_within(1.0)
    assert time.monotonic() - started >= 1.0, "no Register within the second after the refusal"
    assert holder.rejection is None
    assert [c.type for c in hub.contracts()] == ["ct.Clash"]


async def test_a_new_version_of_a_changed_type_is_not_a_conflict(hub: FakeHub) -> None:
    @message_type("ct.Grow", version=1)
    @dataclass
    class GrowOne:
        a: int

    @message_type("ct.Grow", version=2)
    @dataclass
    class GrowTwo:
        a: str

    old, new = _app(hub, instance_id="i-1"), _app(hub, instance_id="i-2")

    @old.command_handler
    async def one(command: GrowOne) -> None: ...

    @new.command_handler
    async def two(command: GrowTwo) -> None: ...

    for app in (old, new):
        await app.start()
        s = await hub.next_stream()
        await s.recv_register()
        await s.ack(ack("hub-1"))
        await app.ready(2.0)
    assert [(c.type, c.payload_version) for c in hub.contracts()] == [("ct.Grow", 1), ("ct.Grow", 2)]
    assert old.rejection is None
    assert new.rejection is None


async def test_a_hub_with_the_catalogue_off_ignores_the_contracts(hub: FakeHub) -> None:
    hub.catalogue = False
    app = _app(hub)
    _register(app)
    await app.start()
    register = await _first_register(hub)
    assert len(register.contracts) == 7, "the library declares them all the same"
    assert hub.contracts() == []


async def test_start_leaves_a_started_app_with_contracts_in_every_hub(hub: FakeHub, hub2: FakeHub) -> None:
    app = await start_app([hub, hub2], store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False)
    del app
    first, second = await hub.next_stream(), await hub2.next_stream()
    assert (await first.recv_register()).contracts == (await second.recv_register()).contracts


# What the app declares, read from code (G-33).


def _contracts_app(hub: FakeHub) -> App:
    app = _app(hub)
    _register(app)
    _events(app)
    app.saga("payment")(PaymentSaga)
    return app


def test_contracts_list_every_handled_type_and_consumed_event(hub: FakeHub) -> None:
    contracts = _contracts_app(hub).contracts()
    assert isinstance(contracts.messages, tuple)
    assert [m.type for m in contracts.messages] == [
        "ct.Cancel",
        "ct.Export",
        "ct.GetOrder",
        "ct.PlaceOrder",
        "ct.Prices",
        "ct.Watch",
        "ct.WatchAll",
    ]
    kinds = {m.type: m.kind for m in contracts.messages}
    assert kinds == {
        "ct.Cancel": "command",
        "ct.Export": "streaming-query",
        "ct.GetOrder": "query",
        "ct.PlaceOrder": "command",
        "ct.Prices": "query",
        "ct.Watch": "subscription-query",
        "ct.WatchAll": "subscription-query",
    }
    by_type = {m.type: m for m in contracts.messages}
    place = by_type["ct.PlaceOrder"]
    assert place.version == 2
    assert place.schema["title"] == "ct.PlaceOrder"
    assert place.response_schema is not None
    assert place.response_schema["title"] == "ct.OrderPlaced"
    assert by_type["ct.Cancel"].response_schema is not None
    assert by_type["ct.Cancel"].response_schema["title"] == "ct.Cancel.Response"
    export = by_type["ct.Export"]
    assert export.version == 5
    assert export.response_schema is not None
    assert export.response_schema["title"] == "ct.Row"
    watch = by_type["ct.Watch"]
    assert watch.response_schema is not None
    assert watch.response_schema["title"] == "ct.Watch.Response"
    assert isinstance(contracts.events, tuple)
    assert {e.type: e.version for e in contracts.events} == {
        "ct.Paid": 2,
        "ct.SagaStarted": 7,
        "ct.Shipped": 1,
    }
    assert all(e.schema["title"] == e.type for e in contracts.events)
    assert "snodra.SagaCommandFailed" not in {e.type for e in contracts.events}


async def test_contracts_are_the_ones_every_register_carries(hub: FakeHub) -> None:
    app = _contracts_app(hub)
    before = app.contracts()
    await app.start()
    s = await hub.next_stream()
    register = await s.recv_register()
    await s.ack(ack("hub-1"))
    after = app.contracts()
    assert before == after
    assert {(m.type, m.version) for m in after.messages} == {(c.type, c.payload_version) for c in register.contracts}
    assert {(e.type, e.version) for e in after.events} == {
        (e.type, e.payload_version) for e in register.event_contracts
    }


async def test_contracts_leave_out_the_events_only_a_disabled_saga_consumes(hub: FakeHub) -> None:
    """``sagas_enabled=False`` runs no registered saga: an event only it consumes is not declared, before start and
    after it, where the contracts are the ones every ``Register`` carries."""
    app = _app(hub, sagas_enabled=False)
    _register(app)
    _events(app)
    app.saga("payment")(PaymentSaga)
    before = app.contracts()
    types = {e.type for e in before.events}
    assert "ct.SagaStarted" not in types
    assert "ct.Paid" in types  # still consumed by the event handler
    await app.start()
    s = await hub.next_stream()
    register = await s.recv_register()
    await s.ack(ack("hub-1"))
    after = app.contracts()
    assert before == after
    assert {e.type for e in after.events} == {e.type for e in register.event_contracts}
