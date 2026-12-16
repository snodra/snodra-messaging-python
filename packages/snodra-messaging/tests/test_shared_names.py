"""The public API uses the words every official library shares
(https://snodra.damoreira.com/docs/library-authors/writing-a-library/#names), in snake_case."""

import asyncio
from collections.abc import AsyncIterator

from fakehub import FakeHub
from helpers import GetOrder, GetStock, Placed, PlaceOrder, Stock, acknowledged, new_app, start_app
from snodra import App, CommandBus, EventBus, GatherStream, Part, QueryBus, SagaContext, Settings
from snodra._hubpb import hub_pb2


def _part(id: str, seq: int, instance: str, payload: bytes) -> hub_pb2.ServerMessage:
    return hub_pb2.ServerMessage(
        part=hub_pb2.ReplyPart(
            request_id=id, seq=seq, responder_service="A", responder_instance=instance, payload=payload
        )
    )


def test_the_buses_carry_the_shared_names() -> None:
    app = App(Settings(service_name="orders-service", hub_enabled=False))
    assert isinstance(app.commands, CommandBus)
    assert isinstance(app.queries, QueryBus)
    assert isinstance(app.events, EventBus)
    for gone in ("send", "query", "gather", "stream", "subscribe", "publish", "pause_processor", "resume_processor"):
        assert not hasattr(app, gone), f"App.{gone} is replaced by a bus or processor_control"
    assert {"send", "scatter_gather", "scatter_gather_stream", "stream", "subscribe"} <= set(dir(app.queries))
    assert {"pause", "resume"} <= set(dir(app.processor_control))
    for name in (
        "command_handler",
        "query_handler",
        "streaming_query_handler",
        "subscription_query_handler",
        "event_handler",
        "idempotent_command_handler",
        "idempotent_event_handler",
        "reset_handler",
    ):
        assert callable(getattr(app, name)), name
    for gone in ("stream_handler", "subscription_handler"):
        assert not hasattr(app, gone)


def test_the_saga_context_carries_the_shared_names() -> None:
    for name in ("associate_with", "remove_association_with", "end", "deadlines", "send", "publish"):
        assert hasattr(SagaContext, name), name
    for gone in ("schedule", "cancel", "cancel_deadline", "cancel_deadlines", "cancel_all"):
        assert not hasattr(SagaContext, gone), f"SagaContext.{gone} is SagaContext.deadlines'"


async def test_a_point_query_is_sent_on_the_query_bus(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await acknowledged(hub)
    call = asyncio.create_task(app.queries.send(GetStock("sku-1"), Stock))
    r = await s.recv_request()
    assert (r.kind, r.mode, r.type) == (hub_pb2.QUERY, hub_pb2.UNARY, "orders.GetStock")
    await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=r.id, payload=b'{"count":3}')))
    assert await call == Stock(3)


async def test_a_command_is_sent_on_the_command_bus(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await acknowledged(hub)
    call = asyncio.create_task(app.commands.send(PlaceOrder("o-1", ["one"]), Placed))
    r = await s.recv_request()
    assert (r.kind, r.type) == (hub_pb2.COMMAND, "orders.PlaceOrder")
    await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=r.id, payload=b'{"orderId":"o-1","total":1}')))
    assert await call == Placed("o-1", 1)


async def test_scatter_gather_stream_yields_each_part_as_it_arrives(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await acknowledged(hub)
    seen: list[Part[Stock]] = []
    first = asyncio.Event()

    async def read() -> None:
        async with app.queries.scatter_gather_stream(GetStock("sku-1"), Stock) as parts:
            assert isinstance(parts, GatherStream)
            async for part in parts:
                seen.append(part)
                first.set()

    reader = asyncio.create_task(read())
    r = await s.recv_request()
    assert r.mode == hub_pb2.SCATTER_GATHER
    await s.send(_part(r.id, 0, "a1", b'{"count":1}'))
    await asyncio.wait_for(first.wait(), 1.0)  # before the end
    assert seen == [Part("A", "a1", Stock(1), None)]
    await s.send(_part(r.id, 1, "a2", b'{"count":2}'))
    await s.send(hub_pb2.ServerMessage(end=hub_pb2.ReplyEnd(request_id=r.id, parts=2)))
    await asyncio.wait_for(reader, 1.0)
    assert [p.instance for p in seen] == ["a1", "a2"]


async def test_scatter_gather_is_the_gather_of_the_query_bus(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await acknowledged(hub)
    call = asyncio.create_task(app.queries.scatter_gather(GetStock("sku-1"), Stock))
    r = await s.recv_request()
    await s.send(_part(r.id, 0, "a1", b'{"count":1}'))
    await s.send(hub_pb2.ServerMessage(end=hub_pb2.ReplyEnd(request_id=r.id, parts=1)))
    assert [p.value for p in (await call).parts] == [Stock(1)]


async def test_the_streaming_and_subscription_handlers_are_registered_by_their_shared_names(hub: FakeHub) -> None:
    app = new_app(hub)

    @app.streaming_query_handler
    async def stock(q: GetStock) -> AsyncIterator[Stock]:
        yield Stock(1)

    @app.subscription_query_handler(update=Stock)
    async def order(q: GetOrder) -> Placed:
        return Placed(q.order_id, 1)

    await app.start()
    s = await hub.next_stream()
    r = await s.recv_register()
    assert sorted(r.query_types) == ["orders.GetOrder", "orders.GetStock"]
    assert list(r.subscription_query_types) == ["orders.GetOrder"]


def test_an_event_handler_names_its_processor_with_processing_group() -> None:
    import inspect

    for name in ("event_handler", "idempotent_event_handler"):
        parameters = inspect.signature(getattr(App, name)).parameters
        assert "processing_group" in parameters, name
        assert "processor" not in parameters, name
