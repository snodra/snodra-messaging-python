"""The in-process hub: services with their real Connect streams, without an external hub.

The five behaviours the brief names (a command and a point query between two services, a scatter-gather, a stream and a
subscription, a processor control) and, through a raw stream, the routing the hub does itself: exact contract versions,
``NO_HANDLER``, per-hub identity, registration ownership, a multi-part request of another kind and a sender that leaves.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import grpc
import pytest
from eventhelpers import OrderPlaced
from helpers import (
    GetOrder,
    ListOrders,
    Placed,
    PlaceOrder,
    WatchInitial,
    WatchOrders,
    WatchUpdate,
    eventually,
    new_app,
)
from snodra import (
    App,
    ErrorCode,
    HubError,
    MemoryEventStore,
    MemoryStore,
    Notice,
    NoticeKind,
    current_message,
    message_type,
)
from snodra._hubpb import hub_pb2
from snodra._versions import PAYLOAD_HEADER, RESPONSE_HEADER
from snodra.testing import ControlRequest, InProcessHub
from test_fakehub import Client, register


@message_type("hub.Ask", version=2)
@dataclass
class Ask:
    q: str


@message_type("hub.Answer", version=2)
@dataclass
class Answer:
    a: str


@message_type("hub.StreamAsk", version=2)
@dataclass
class StreamAsk:
    q: str


@message_type("hub.Watch", version=2)
@dataclass
class Watch:
    topic: str


def _app(hub: InProcessHub, service_name: str = "orders", instance_id: str = "i-1", **settings: Any) -> App:
    return new_app([], hub_address=(hub.address,), service_name=service_name, instance_id=instance_id, **settings)


async def _raw(channel: grpc.aio.Channel, instance: str = "raw-1") -> Client:
    """A raw stream registered with the hub, whose frames the test scripts."""
    client = Client(channel)
    await client.write(register("raw", instance))
    assert (await client.read()).register_ack.hub_id
    return client


def _request(id: str, **fields: object) -> hub_pb2.ClientMessage:
    """A query or command request from the test, its type :class:`PlaceOrder`'s by default."""
    values: dict[str, object] = {
        "id": id,
        "kind": hub_pb2.COMMAND,
        "type": "orders.PlaceOrder",
        "payload": b'{"orderId":"a","lines":[]}',
    }
    values.update(fields)
    return hub_pb2.ClientMessage(request=hub_pb2.Request(**values))  # type: ignore[arg-type]


async def test_two_services_exchange_a_command_through_the_hub() -> None:
    async with InProcessHub() as hub:
        owner, caller = _app(hub, instance_id="o-1"), _app(hub, "client", "c-1")

        @owner.command_handler
        async def place(command: PlaceOrder) -> Placed:
            return Placed(command.order_id, len(command.lines))

        @owner.query_handler
        async def get(query: GetOrder) -> Placed:
            return Placed(query.order_id, 5)

        async with owner, caller:
            await owner.ready(5)
            await caller.ready(5)
            assert hub.registered() == ["c-1", "o-1"]
            assert await caller.commands.send(PlaceOrder("a", ["one", "two"]), Placed) == Placed("a", 2)
            assert await caller.queries.send(GetOrder("a"), Placed) == Placed("a", 5)
    assert hub.registered() == []


async def test_a_type_nobody_serves_is_no_handler() -> None:
    async with InProcessHub() as hub, _app(hub, "client", "c-1") as caller:
        await caller.ready(5)
        with pytest.raises(HubError) as error:
            await caller.queries.send(GetOrder("a"), Placed)
        assert error.value.code == ErrorCode.NO_HANDLER
        assert error.value.detail is None  # nothing of the type is live: the plain text names no version


async def test_a_scatter_gather_collects_every_instance() -> None:
    async with InProcessHub() as hub:
        a, b = _app(hub, instance_id="o-1"), _app(hub, instance_id="o-2")

        async def get(query: GetOrder) -> Placed:
            return Placed(query.order_id, 7)

        for app in (a, b):
            app.query_handler(get)
        async with a, b:
            await a.ready(5)
            await b.ready(5)
            gathered = await a.queries.scatter_gather(GetOrder("o"), Placed)
            assert sorted((part.service, part.instance) for part in gathered.parts) == [
                ("orders", "o-1"),
                ("orders", "o-2"),
            ]
            assert [part.value for part in gathered.parts] == [Placed("o", 7)] * 2
            assert (gathered.failed, gathered.timed_out) == (0, 0)


async def test_a_streaming_query_yields_every_item() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.streaming_query_handler
        async def items(q: ListOrders) -> AsyncIterator[Placed]:
            for i in range(5):
                yield Placed(q.order_id, i)

        async with owner, _app(hub, "client", "c-1") as caller:
            await owner.ready(5)
            await caller.ready(5)
            # A credit of 2 makes the client refill through the hub, not only receive the first two items.
            async with caller.queries.stream(ListOrders("a"), Placed, initial_credit=2) as stream:
                assert [p.total async for p in stream] == list(range(5))


async def test_a_subscription_receives_its_updates() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.subscription_query_handler(update=WatchUpdate)
        async def updates(q: WatchOrders) -> WatchInitial:
            return WatchInitial(q.topic, 0)

        async with owner, _app(hub, "client", "c-1") as caller:
            await owner.ready(5)
            await caller.ready(5)
            async with caller.queries.subscribe(WatchOrders("t"), WatchInitial, WatchUpdate, initial_credit=1) as sub:
                assert sub.initial == WatchInitial("t", 0)
                for n in range(4):
                    assert updates.emit(lambda q: q.topic == "t", WatchUpdate("t", n)) == 1
                updates.complete(lambda q: True)
                assert [u.value async for u in sub] == list(range(4))


async def test_a_processor_control_reaches_its_instance() -> None:
    async with InProcessHub() as hub:
        store = MemoryStore()
        owner = _app(hub, store=store, event_store=MemoryEventStore())

        @owner.event_handler
        async def on_order(event: OrderPlaced) -> None:
            pass

        async with owner:
            await owner.ready(5)
            reply = await hub.control("i-1", ControlRequest(processor="default", pause={}))
            assert (reply.WhichOneof("result"), reply.ok.detail) == ("ok", "paused")
            assert (await store.control.get("default")).paused_by == reply.control_id
            resume = ControlRequest(control_id="r-1", processor="default", resume={})
            assert (await hub.control("i-1", resume)).control_id == "r-1"
            assert not (await store.control.get("default")).paused
            unknown = ControlRequest(processor="audit", pause={})
            assert (await hub.control("i-1", unknown)).refused.code == hub_pb2.CONTROL_REFUSAL_UNKNOWN_PROCESSOR
            with pytest.raises(ConnectionError):
                await hub.control("nobody", ControlRequest(processor="default", pause={}))


async def test_the_versions_the_headers_name_choose_the_live_contract() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")
        seen: list[dict[str, str]] = []

        @owner.command_handler
        async def place(command: PlaceOrder) -> Placed:
            info = current_message()
            assert info is not None
            seen.append(dict(info.headers))
            return Placed(command.order_id, 1)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            await raw.write(_request("r-1", headers={PAYLOAD_HEADER: "02"}))
            error = (await raw.read()).error
            assert (error.request_id, error.code) == ("r-1", hub_pb2.INVALID_REQUEST)
            assert error.message == f"invalid request: {PAYLOAD_HEADER} must be a positive integer"
            await raw.write(_request("r-2", headers={PAYLOAD_HEADER: "2", RESPONSE_HEADER: "2"}))
            error = (await raw.read()).error
            assert (error.code, error.message) == (
                hub_pb2.NO_HANDLER,
                "no handler for orders.PlaceOrder (payload 2, response 2); live: (payload 1, response 1)",
            )
            assert seen == []  # the hub forwarded neither
            # The headers reach the handler as the sender wrote them; the hub adds nothing.
            await raw.write(_request("r-3", headers={PAYLOAD_HEADER: "1", RESPONSE_HEADER: "1", "x-trace": "kept"}))
            assert (await raw.read()).reply.request_id == "r-3"
            assert seen[0][PAYLOAD_HEADER] == "1"
            assert seen[0][RESPONSE_HEADER] == "1"
            assert seen[0]["x-trace"] == "kept"
            await raw.close()


async def test_every_mode_routes_by_the_contract_its_headers_name() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.query_handler
        async def ask(query: Ask) -> Answer:
            return Answer(query.q)

        @owner.streaming_query_handler
        async def stream(query: StreamAsk) -> AsyncIterator[Answer]:
            yield Answer(query.q)

        @owner.subscription_query_handler(update=Answer)
        async def watch(query: Watch) -> Answer:
            return Answer(query.topic)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            for id_, type_, mode in (
                ("s-1", "hub.Ask", hub_pb2.SCATTER_GATHER),
                ("t-1", "hub.StreamAsk", hub_pb2.STREAMING),
                ("w-1", "hub.Watch", hub_pb2.SUBSCRIPTION),
            ):
                await raw.write(_request(id_, type=type_, kind=hub_pb2.QUERY, mode=mode, payload=b'{"q":"a"}'))
                error = (await raw.read()).error
                assert (error.request_id, error.code) == (id_, hub_pb2.NO_HANDLER)
                assert error.message == f"no handler for {type_} (payload 1, response 1); live: (payload 2, response 2)"
            await raw.write(
                _request(
                    "s-2",
                    type="hub.Ask",
                    kind=hub_pb2.QUERY,
                    mode=hub_pb2.SCATTER_GATHER,
                    headers={PAYLOAD_HEADER: "2", RESPONSE_HEADER: "2"},
                    payload=b'{"q":"a"}',
                )
            )
            part = (await raw.read()).part
            assert (part.request_id, part.seq, part.responder_instance) == ("s-2", 0, "o-1")
            assert (await raw.read()).end == hub_pb2.ReplyEnd(request_id="s-2", parts=1)
            await raw.close()


async def test_two_hubs_of_an_instance_and_a_type_one_service_owns() -> None:
    async with InProcessHub() as first, InProcessHub() as second:
        owner = _app(first, instance_id="o-1")
        caller = new_app([], hub_address=(first.address, second.address), service_name="client", instance_id="c-1")

        @owner.query_handler
        async def get(query: GetOrder) -> Placed:
            return Placed(query.order_id, 1)

        async with owner, caller:
            await owner.ready(5)
            await caller.ready(5)
            assert len(set(caller.hub_ids())) == 2
            assert await caller.queries.send(GetOrder("a"), Placed) == Placed("a", 1)
            rival = _app(first, "rival", "r-1")

            @rival.query_handler
            async def get_rival(query: GetOrder) -> Placed:
                return Placed(query.order_id, 9)

            async with rival:
                await eventually(lambda: rival.rejection is not None, 5.0)
                rejection = rival.rejection
                assert rejection is not None
                assert (rejection.code, rejection.message) == (
                    "ALREADY_EXISTS",
                    "type orders.GetOrder is owned by service orders",
                )
            conflicting = _app(first, "conflicting", "x-1")

            @conflicting.command_handler
            async def get_conflicting(query: GetOrder) -> Placed:  # the same type, another kind
                return Placed(query.order_id, 9)

            async with conflicting:
                await eventually(lambda: conflicting.rejection is not None, 5.0)
                rejection = conflicting.rejection
                assert rejection is not None
                assert (rejection.code, rejection.message) == (
                    "ALREADY_EXISTS",
                    "type orders.GetOrder is owned as QUERY by service orders",
                )


async def test_a_multi_part_request_of_a_command_is_refused_and_a_unary_one_is_forwarded() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")
        called: list[str] = []

        @owner.command_handler
        async def place(command: PlaceOrder) -> Placed:
            called.append(command.order_id)
            return Placed(command.order_id, 1)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            await raw.write(_request("g-1", mode=hub_pb2.SCATTER_GATHER))
            error = (await raw.read()).error
            assert (error.code, error.message) == (
                hub_pb2.INVALID_REQUEST,
                "invalid request: orders.PlaceOrder is a command; scatter_gather is for queries",
            )
            # Unary, the hub forwards it whatever the request kind says, and the handler answers the sender.
            await raw.write(_request("u-1"))
            assert (await raw.read()).reply.request_id == "u-1"
            assert called == ["a"]
            await raw.close()


async def _frame(client: Client, kind: str, within: float = 5.0) -> hub_pb2.ServerMessage:
    """The next frame of kind, skipping the others."""
    while True:
        message = await client.read(within)
        if message.WhichOneof("message") == kind:
            return message


async def test_a_duplicate_id_is_refused_and_the_earlier_request_stays() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")
        held = asyncio.Event()

        @owner.query_handler
        async def get(query: GetOrder) -> Placed:
            await held.wait()
            return Placed(query.order_id, 1)

        @owner.streaming_query_handler
        async def items(q: ListOrders) -> AsyncIterator[Placed]:
            yield Placed(q.order_id, 0)
            await held.wait()

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            await raw.write(_request("u-1", type="orders.GetOrder", kind=hub_pb2.QUERY, payload=b'{"orderId":"a"}'))
            await raw.write(_request("u-1", type="orders.GetOrder", kind=hub_pb2.QUERY, payload=b'{"orderId":"a"}'))
            error = (await _frame(raw, "error")).error
            assert (error.request_id, error.code, error.message) == (
                "u-1",
                hub_pb2.INVALID_REQUEST,
                "invalid request: duplicate id",
            )
            # A streaming call's derived target id is pending too, while the stream runs.
            await raw.write(
                _request("t-1", type="orders.ListOrders", kind=hub_pb2.QUERY, mode=hub_pb2.STREAMING, initial_credit=1)
            )
            assert (await _frame(raw, "part")).part.request_id == "t-1"
            await raw.write(_request("t-1#1", type="orders.GetOrder", kind=hub_pb2.QUERY, payload=b'{"orderId":"a"}'))
            assert (await _frame(raw, "error")).error.message == "invalid request: duplicate id"
            held.set()
            assert (await _frame(raw, "reply")).reply.request_id == "u-1"  # the first request was untouched
            await raw.close()


async def test_a_subscription_update_target_id_is_not_pending() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")
        held = asyncio.Event()

        @owner.subscription_query_handler(update=WatchUpdate)
        async def updates(q: WatchOrders) -> WatchInitial:
            await held.wait()  # the initial request stays in flight meanwhile
            return WatchInitial(q.topic, 0)

        @owner.query_handler
        async def get(query: GetOrder) -> Placed:
            return Placed(query.order_id, 2)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            subscription = _request(
                "w-1",
                type="orders.WatchOrders",
                kind=hub_pb2.QUERY,
                mode=hub_pb2.SUBSCRIPTION,
                payload=b'{"topic":"t"}',
                initial_credit=1,
            )
            await raw.write(subscription)
            await raw.write(subscription)
            assert (await _frame(raw, "error")).error.message == "invalid request: duplicate id"
            # The initial request is `<id>#0` and is still in flight: it is pending too.
            await raw.write(_request("w-1#0", type="orders.GetOrder", kind=hub_pb2.QUERY, payload=b'{"orderId":"a"}'))
            assert (await _frame(raw, "error")).error.message == "invalid request: duplicate id"
            # An update target's id is no pending id (protocol.md:731-735): a request with it is routed normally.
            await raw.write(_request("w-1#1", type="orders.GetOrder", kind=hub_pb2.QUERY, payload=b'{"orderId":"a"}'))
            assert (await _frame(raw, "reply")).reply.request_id == "w-1#1"
            held.set()
            assert (await _frame(raw, "part")).part.seq == 1
            await raw.close()


async def test_a_registered_command_type_is_refused_in_a_multi_part_mode_and_forwarded_unary() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.command_handler
        async def place(command: PlaceOrder) -> Placed:
            return Placed(command.order_id, 3)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            # The request kind is QUERY, so only the registered kind can refuse it.
            await raw.write(_request("g-1", mode=hub_pb2.SCATTER_GATHER, kind=hub_pb2.QUERY))
            error = (await _frame(raw, "error")).error
            assert (error.code, error.message) == (
                hub_pb2.INVALID_REQUEST,
                "invalid request: orders.PlaceOrder is a command; scatter_gather is for queries",
            )
            # Unary, the hub forwards a query for the command type, and the owner's handler table answers NO_HANDLER.
            await raw.write(_request("u-1", kind=hub_pb2.QUERY))
            reply = (await _frame(raw, "reply")).reply
            assert (reply.request_id, reply.error.code) == ("u-1", hub_pb2.NO_HANDLER)
            await raw.close()


async def test_a_newer_stream_replaces_the_older_one_and_heartbeats_are_echoed() -> None:
    async with InProcessHub() as hub, grpc.aio.insecure_channel(hub.address) as channel:
        older = await _raw(channel, "r-1")
        await older.write(hub_pb2.ClientMessage(heartbeat=hub_pb2.Heartbeat(sent_at_ms=11)))
        assert (await _frame(older, "heartbeat")).heartbeat.sent_at_ms == 11
        newer = Client(channel)
        await newer.write(register("raw", "r-1"))
        assert (await newer.read()).register_ack.hub_id
        assert hub.registered() == ["r-1"]
        assert await older.status() == grpc.StatusCode.OK  # the older RPC ends
        await newer.write(hub_pb2.ClientMessage(heartbeat=hub_pb2.Heartbeat(sent_at_ms=12)))
        assert (await _frame(newer, "heartbeat")).heartbeat.sent_at_ms == 12
        await newer.close()
        await older.close()


async def test_a_subscription_ends_at_max_results() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.subscription_query_handler(update=WatchUpdate)
        async def updates(q: WatchOrders) -> WatchInitial:
            return WatchInitial(q.topic, 0)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            await raw.write(
                _request(
                    "w-1",
                    type="orders.WatchOrders",
                    kind=hub_pb2.QUERY,
                    mode=hub_pb2.SUBSCRIPTION,
                    payload=b'{"topic":"t"}',
                    initial_credit=64,
                    max_results=2,
                )
            )
            assert (await _frame(raw, "part")).part.seq == 1
            for n in range(3):
                updates.emit(lambda q: q.topic == "t", WatchUpdate("t", n))
            assert [(await _frame(raw, "part")).part.seq for _ in range(2)] == [2, 3]
            end = (await _frame(raw, "end")).end
            assert (end.parts, end.failed, end.HasField("error")) == (3, 0, False)
            await raw.close()


async def test_a_subscription_buffer_overflow_ends_it_with_resource_exhausted() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")

        @owner.subscription_query_handler(update=WatchUpdate)
        async def updates(q: WatchOrders) -> WatchInitial:
            return WatchInitial(q.topic, 0)

        async with owner, grpc.aio.insecure_channel(hub.address) as channel:
            await owner.ready(5)
            raw = await _raw(channel)
            await raw.write(
                _request(
                    "w-1",
                    type="orders.WatchOrders",
                    kind=hub_pb2.QUERY,
                    mode=hub_pb2.SUBSCRIPTION,
                    payload=b'{"topic":"t"}',
                    initial_credit=1,  # the initial part takes it: every update waits in the buffer
                )
            )
            assert (await _frame(raw, "part")).part.seq == 1
            for n in range(257):  # 256 wait in the buffer, the 257th ends the subscription
                updates.emit(lambda q: q.topic == "t", WatchUpdate("t", n))
            error = (await _frame(raw, "end")).end.error
            assert (error.code, error.message) == (
                hub_pb2.RESOURCE_EXHAUSTED,
                "subscriber buffer (256) exceeded",
            )
            await raw.close()


async def test_a_sender_that_leaves_ends_its_stream_and_the_handler_stops() -> None:
    async with InProcessHub() as hub:
        owner = _app(hub, instance_id="o-1")
        stopped = asyncio.Event()

        @owner.streaming_query_handler
        async def items(q: ListOrders) -> AsyncIterator[Placed]:
            yield Placed(q.order_id, 0)
            try:
                await asyncio.sleep(30)
            finally:
                stopped.set()

        async with owner, _app(hub, "client", "c-1") as caller:
            await owner.ready(5)
            await caller.ready(5)
            stream = caller.queries.stream(ListOrders("a"), Placed)
            async with stream as items_:
                assert await anext(items_.__aiter__()) == Placed("a", 0)
            async with asyncio.timeout(5):
                await stopped.wait()  # the hub cancelled the handler with its sender


async def test_notify_sends_a_notice_to_an_instance() -> None:
    heard: list[Notice] = []
    async with InProcessHub() as hub:
        app = new_app([], hub_address=(hub.address,), service_name="orders", instance_id="i-1", on_notice=heard.append)
        async with app:
            await app.ready(5)
            retire_at = datetime(2027, 1, 15, 8, 0, tzinfo=UTC)
            hub.notify("i-1", Notice(NoticeKind.DEPRECATED, "orders.PlaceOrder", 1, 2, False, "use v2", retire_at, ""))
            hub.notify("i-1", Notice(NoticeKind.UNKNOWN, "orders.Later", 1, 0, True, "new", None, "ignored"))
            await eventually(lambda: len(heard) == 2)
            (hub_id,) = app.hub_ids()
            assert heard == [
                Notice(NoticeKind.DEPRECATED, "orders.PlaceOrder", 1, 2, False, "use v2", retire_at, hub_id),
                Notice(NoticeKind.UNKNOWN, "orders.Later", 1, 0, True, "new", None, hub_id),
            ]
            with pytest.raises(ConnectionError, match="not registered"):
                hub.notify("i-2", heard[0])
