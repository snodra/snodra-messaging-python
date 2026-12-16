"""The schema version headers: what every request and every event carries, what a consumer does with another version.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (Request headers, Event versions).
"""

import asyncio
import logging
from collections.abc import AsyncIterator
from dataclasses import dataclass, replace
from typing import Any

import pytest
from eventhelpers import RecordingEventStore, ScriptedEventStore, ScriptedSubscription, dead_letter, delivery
from fakehub import FakeHub
from helpers import SCALED, acknowledged, eventually, new_app, processors_of
from snodra import (
    App,
    InvalidContract,
    JsonCodec,
    MemoryEventStore,
    MemoryStore,
    ReservedHeader,
    SagaContext,
    message_type,
    saga_start,
)
from snodra._contracts import response_document
from snodra._deadletters import DeadLetters
from snodra._events import EventRegistry
from snodra._eventstore import EventHeaders
from snodra._hubpb import hub_pb2
from snodra._registry import response_type
from snodra._saga_dispatch import _command_headers, _command_versions, _event_headers
from snodra._store import DeadLetterReason, SagaDispatchDocument
from snodra._store import DispatchKind as Kind
from snodra._timings import Timings
from snodra._versions import (
    MAX_SKIPPED_VERSIONS,
    PAYLOAD_HEADER,
    RESPONSE_HEADER,
    MalformedRecordedVersion,
    RequestVersions,
    SkippedVersions,
    header_version,
    parse_version,
    recorded_version,
    recorded_versions,
    response_version,
)


@message_type("v.Ask", version=2)
@dataclass
class Ask:
    n: int


@message_type("v.Answer", version=3)
@dataclass
class Answer:
    n: int


@dataclass
class Plain:
    n: int


@message_type("v.Rows", version=5)
@dataclass
class Rows:
    n: int


@message_type("v.Row", version=4)
@dataclass
class Row:
    n: int


@message_type("v.Watch", version=7)
@dataclass
class Watch:
    n: int


@message_type("v.Balance", version=6)
@dataclass
class Balance:
    n: int


@dataclass
class Change:
    n: int


@message_type("v.Cmd", version=9)
@dataclass
class Cmd:
    n: int


@message_type("v.Quiet")
@dataclass
class Quiet:
    n: int


@message_type("v.Fact", version=2)
@dataclass
class Fact:
    n: int


@message_type("v.Fact", version=3)
@dataclass
class FactThree:
    n: int


def _register_all(app: App) -> None:
    @app.query_handler
    async def ask(query: Ask) -> Answer:
        return Answer(query.n)

    @app.streaming_query_handler
    async def rows(query: Rows) -> AsyncIterator[Row]:
        yield Row(query.n)

    @app.subscription_query_handler(update=Change)
    async def watch(query: Watch) -> Balance:
        return Balance(query.n)

    @app.command_handler
    async def cmd(command: Cmd) -> None:
        return None


# ---- the parser ------------------------------------------------------------------------------


@pytest.mark.parametrize("text", ["1", "2", "10", "4294967295", "123456789"])
def test_a_version_is_ascii_digits_without_a_leading_zero_up_to_uint32(text: str) -> None:
    assert parse_version(text) == int(text)


@pytest.mark.parametrize(
    "text", ["", "0", "01", "-1", "+1", " 1", "1 ", "4294967296", "1.0", "1e2", "abc", "٣", "99999999999"]
)
def test_anything_else_is_malformed(text: str) -> None:
    assert parse_version(text) is None


def test_an_absent_header_reads_1_and_a_malformed_one_is_none() -> None:
    assert header_version({}) == 1
    assert header_version({PAYLOAD_HEADER: "5"}) == 5
    assert header_version({PAYLOAD_HEADER: "x"}) is None
    assert header_version({RESPONSE_HEADER: "7"}, RESPONSE_HEADER) == 7


def test_each_stored_version_is_read_on_its_own() -> None:
    assert recorded_versions({}) == RequestVersions(1, 1), "an entry stored before versions were recorded"
    assert recorded_versions({PAYLOAD_HEADER: "2", RESPONSE_HEADER: "3"}) == RequestVersions(2, 3)
    assert recorded_versions({PAYLOAD_HEADER: "3"}) == RequestVersions(3, 1), "absent reads 1"
    assert recorded_versions({RESPONSE_HEADER: "4"}) == RequestVersions(1, 4)


@pytest.mark.parametrize("bad", ["bad", "0", "01", "-1", "", " 1", "4294967296", "1.5"])
def test_a_stored_version_that_is_present_and_malformed_is_invalid(bad: str) -> None:
    with pytest.raises(MalformedRecordedVersion, match=PAYLOAD_HEADER):
        recorded_versions({PAYLOAD_HEADER: bad, RESPONSE_HEADER: "2"})
    with pytest.raises(MalformedRecordedVersion, match=RESPONSE_HEADER):
        recorded_versions({PAYLOAD_HEADER: "3", RESPONSE_HEADER: bad})
    with pytest.raises(MalformedRecordedVersion):
        recorded_version({PAYLOAD_HEADER: bad})


def test_the_relay_reads_a_good_stored_version_beside_an_absent_one_and_refuses_a_malformed_one() -> None:
    assert _command_versions(_entry({"correlation-id": "c-9", PAYLOAD_HEADER: "3"})) == RequestVersions(3, 1)
    with pytest.raises(MalformedRecordedVersion):
        _command_versions(_entry({"correlation-id": "c-9", PAYLOAD_HEADER: "3", RESPONSE_HEADER: "bad"}))
    with pytest.raises(MalformedRecordedVersion):
        _event_headers(_entry({"correlation-id": "c-9", PAYLOAD_HEADER: "bad"}, Kind.EVENT))
    assert _event_headers(_entry({"correlation-id": "c-9"}, Kind.EVENT))[EventHeaders.SCHEMA_VERSION] == "1"
    assert (
        _event_headers(_entry({"correlation-id": "c-9", PAYLOAD_HEADER: "5"}, Kind.EVENT))[EventHeaders.SCHEMA_VERSION]
        == "5"
    )


def test_the_skipped_version_log_is_bounded(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="snodra")
    skipped = SkippedVersions()
    assert skipped.first("default", "v.Fact", 1) is True
    assert skipped.first("default", "v.Fact", 1) is False, "the same one is reported once"
    reported = 1
    for version in range(2, MAX_SKIPPED_VERSIONS + 500):
        reported += skipped.first("default", "v.Fact", version)
    assert reported == MAX_SKIPPED_VERSIONS
    assert len(skipped) == MAX_SKIPPED_VERSIONS, "it stops adding when full"
    assert skipped.first("default", "v.Other", 1) is False, "a further first skip is not reported"
    notices = [r for r in caplog.records if "too many distinct skipped event versions" in r.getMessage()]
    assert len(notices) == 1, "it says so once"
    assert notices[0].levelno == logging.INFO
    assert "further first skips are not reported" in notices[0].getMessage()
    assert len(skipped) == MAX_SKIPPED_VERSIONS


def test_a_skipped_version_is_due_once_a_minute_and_the_table_is_bounded(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.INFO, logger="snodra")
    skipped = SkippedVersions()
    assert skipped.due("printer", "v.Fact", 2, 1_000) is True
    assert skipped.due("printer", "v.Fact", 2, 60_999) is False, "within the minute"
    assert skipped.due("partner", "v.Fact", 2, 60_999) is True, "per scope"
    assert skipped.due("printer", "v.Fact", 2, 61_000) is True, "a minute later"
    for version in range(3, MAX_SKIPPED_VERSIONS + 100):
        skipped.due("other", "v.Fact", version, 0)
    assert skipped.due("other", "v.New", 1, 0) is False, "a new one is dropped when the table is full"
    assert skipped.due("printer", "v.Fact", 2, 121_000) is True, "a known one is still due"
    notices = [r for r in caplog.records if "too many distinct skipped event versions" in r.getMessage()]
    assert len(notices) == 1


async def test_a_consumer_given_endless_versions_keeps_a_bounded_memory(hub: FakeHub) -> None:
    app, _store, events, _seen = _fact_app(hub)
    sub = await _started(app, events)
    for position in range(MAX_SKIPPED_VERSIONS + 50):
        sub.deliver(
            delivery(
                "v.Fact",
                f"e-{position}",
                b'{"n":1}',
                position=str(position),
                headers={EventHeaders.SCHEMA_VERSION: str(position + 3)},
            )
        )
    await _acked(sub, MAX_SKIPPED_VERSIONS + 50)
    consumer = processors_of(app).consumer("default")
    assert consumer.skipped_total == MAX_SKIPPED_VERSIONS + 50, "every record is still counted"
    assert len(consumer._skipped_versions) == MAX_SKIPPED_VERSIONS


def test_a_saga_reply_is_a_type_not_an_instance() -> None:
    context = SagaContext(
        saga_id="s-1",
        version=0,
        now_ms=0,
        correlation_id="c-1",
        traceparent=None,
        codec=JsonCodec(),
        associations=[],
        type_name_="v.S",
    )
    with pytest.raises(TypeError, match="not an instance"):
        context.send(Charge("o-1"), reply=Charged("o-1"))
    with pytest.raises(TypeError, match="not an instance"):
        context.send(Charge("o-1"), reply="Charged")
    assert context.dispatch == ()
    context.send(Charge("o-1"), reply=Charged)
    context.send(Charge("o-2"), reply=Charged | None)
    context.send(Charge("o-3"), reply=list[Charged])
    entries: tuple[SagaDispatchDocument, ...] = context.dispatch
    versions = [(e.headers[PAYLOAD_HEADER], e.headers[RESPONSE_HEADER]) for e in entries]
    assert versions == [("3", "2"), ("3", "2"), ("3", "1")]


def test_the_dead_letter_skip_count_is_read_only() -> None:
    admin = DeadLetters("log", None, EventRegistry(), JsonCodec(), {"default"}, lambda: 0)
    assert admin.skipped_versions == 0
    with pytest.raises(AttributeError):
        admin.skipped_versions = 5  # type: ignore[misc]


# ---- one function decides the response version -----------------------------------------------


@message_type("p.Ask")
@dataclass
class ParityAsk:
    n: int


@message_type("p.Reply", version=4)
@dataclass
class ParityReply:
    n: int


@dataclass
class ParityPlain:
    n: int


@message_type("p.Item", version=6)
@dataclass
class ParityItem:
    n: int


@message_type("p.Initial", version=8)
@dataclass
class ParityInitial:
    n: int


@dataclass
class ParityUpdate:
    n: int


@pytest.mark.parametrize(
    ("reply", "version"),
    [
        (ParityReply, 4),
        (ParityReply | None, 4),
        (list[ParityReply], 1),
        (list[ParityPlain], 1),
        (ParityPlain, 1),
        (ParityPlain | None, 1),
        (None, 1),
        (dict[str, ParityReply], 1),
        (int, 1),
    ],
    ids=["named", "optional-named", "list-of-named", "list-of-plain", "plain", "optional-plain", "none", "map", "int"],
)
def test_the_header_version_is_the_contract_response_version_for_every_reply_shape(reply: Any, version: int) -> None:
    document = response_document(ParityAsk, reply)
    assert document.version == version
    assert response_version(reply) == document.version


def test_a_subscription_response_version_is_the_initial_types_in_both() -> None:
    for initial, version in ((ParityInitial, 8), (ParityInitial | None, 8), (ParityPlain, 1), (list[ParityInitial], 1)):
        document = response_document(ParityAsk, initial, update=ParityUpdate)
        assert (document.version, response_version(initial)) == (version, version)


async def test_each_handler_kind_declares_what_its_caller_sends(hub: FakeHub) -> None:
    app = new_app(hub)
    _register_all(app)
    await app.start()
    register = await (await hub.next_stream()).recv_register()
    declared = {c.type: (c.payload_version, c.response_version) for c in register.contracts}
    handlers = {h.type: h for h in app._registry.handlers()}
    assert declared == {
        "v.Ask": (2, 3),
        "v.Rows": (5, 4),
        "v.Watch": (7, 6),
        "v.Cmd": (9, 1),
    }
    for type_, (_, response) in declared.items():
        assert response_version(response_type(handlers[type_])) == response, type_


# ---- every request carries both headers, in every mode ---------------------------------------


def _versions(r: hub_pb2.Request) -> tuple[str, str]:
    return r.headers[PAYLOAD_HEADER], r.headers[RESPONSE_HEADER]


def _answer(r: hub_pb2.Request, payload: bytes = b'{"n":1}') -> hub_pb2.ServerMessage:
    return hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=r.id, payload=payload))


async def test_every_mode_sends_both_headers_with_the_declared_versions(hub: FakeHub) -> None:
    app = new_app(hub)
    await app.start()
    s = await acknowledged(hub)
    await app.ready(2.0)

    unary = asyncio.create_task(app.queries.send(Ask(1), Answer))
    r = await s.recv_request()
    assert _versions(r) == ("2", "3")
    await s.send(_answer(r))
    assert await unary == Answer(1)

    plain = asyncio.create_task(app.commands.send(Cmd(1), Plain))
    r = await s.recv_request()
    assert _versions(r) == ("9", "1"), "a plain reply type is version 1"
    await s.send(_answer(r))
    assert await plain == Plain(1)

    optional = asyncio.create_task(app.queries.send(Ask(1), Answer | None))  # type: ignore[arg-type]
    r = await s.recv_request()
    assert _versions(r) == ("2", "3"), "an optional reply has its own version"
    await s.send(_answer(r))
    assert await optional == Answer(1)

    gathered = asyncio.create_task(app.queries.scatter_gather(Ask(1), Answer))
    r = await s.recv_request()
    assert (r.mode, _versions(r)) == (hub_pb2.SCATTER_GATHER, ("2", "3"))
    await s.send(hub_pb2.ServerMessage(end=hub_pb2.ReplyEnd(request_id=r.id, parts=0)))
    await gathered

    async def read_stream() -> None:
        async with app.queries.stream(Rows(1), Row) as items:
            async for _ in items:
                pass

    streamed = asyncio.create_task(read_stream())
    r = await s.recv_request()
    assert (r.mode, _versions(r)) == (hub_pb2.STREAMING, ("5", "4"))
    await s.send(hub_pb2.ServerMessage(end=hub_pb2.ReplyEnd(request_id=r.id, parts=0)))
    await streamed

    async def follow() -> None:
        async with app.queries.subscribe(Watch(1), Balance, Change) as sub:
            async for _ in sub:
                pass

    subscribed = asyncio.create_task(follow())
    r = await s.recv_request()
    assert (r.mode, _versions(r)) == (hub_pb2.SUBSCRIPTION, ("7", "6"))
    await s.send(hub_pb2.ServerMessage(part=hub_pb2.ReplyPart(request_id=r.id, seq=1, payload=b'{"n":1}')))
    await s.send(hub_pb2.ServerMessage(end=hub_pb2.ReplyEnd(request_id=r.id, parts=1)))
    await subscribed


async def test_a_call_that_names_no_result_sends_version_1_of_the_response(hub: FakeHub) -> None:
    app = new_app(hub)
    await app.start()
    s = await acknowledged(hub)
    await app.ready(2.0)
    call = asyncio.create_task(app.commands.send(Cmd(1)))
    r = await s.recv_request()
    assert _versions(r) == ("9", "1")
    await s.send(_answer(r, b"{}"))
    await call


async def test_the_local_path_carries_both_headers_too(hub: FakeHub) -> None:
    app = new_app(hub)
    seen: list[dict[str, str]] = []

    @app.query_handler
    async def ask(query: Ask) -> Answer:
        from snodra import current_message

        info = current_message()
        assert info is not None
        seen.append(dict(info.headers))
        return Answer(query.n)

    @app.command_handler
    async def cmd(command: Cmd) -> Plain:
        from snodra import current_message

        info = current_message()
        assert info is not None
        seen.append(dict(info.headers))
        return Plain(1)

    await app.start()
    assert await app.queries.send(Ask(1), Answer) == Answer(1)
    await app.commands.send(Cmd(1), Plain)
    await app.commands.send(Cmd(1))  # no result named: what this instance's handler answers
    assert [(h[PAYLOAD_HEADER], h[RESPONSE_HEADER]) for h in seen] == [("2", "3"), ("9", "1"), ("9", "1")]


@pytest.mark.parametrize(
    "name",
    [
        "Snodra-Schema-Version",
        "snodra-schema-version",
        "SNODRA-RESPONSE-SCHEMA-VERSION",
        "Snodra-Response-Schema-Version",
    ],
)
async def test_a_user_header_with_a_reserved_version_name_is_refused_before_anything_is_sent(
    hub: FakeHub, name: str
) -> None:
    app = new_app(hub)
    await app.start()
    s = await acknowledged(hub)
    await app.ready(2.0)
    with pytest.raises(ReservedHeader, match="snodra-schema-version"):
        await app.commands.send(Cmd(1), headers={name: "9"})
    with pytest.raises(ReservedHeader):
        await app.queries.send(Ask(1), Answer, headers={name: "9"})
    with pytest.raises(ReservedHeader):
        app.queries.stream(Rows(1), Row, headers={name: "9"})
    with pytest.raises(ReservedHeader):
        app.queries.subscribe(Watch(1), Balance, Change, headers={name: "9"})
    with pytest.raises(ReservedHeader):
        await app.queries.scatter_gather(Ask(1), Answer, headers={name: "9"})
    await s.nothing(0.2, "request")


async def test_a_local_call_refuses_the_reserved_names_too(hub: FakeHub) -> None:
    app = new_app(hub)

    @app.command_handler
    async def cmd(command: Cmd) -> None:
        return None

    await app.start()
    with pytest.raises(ReservedHeader):
        await app.commands.send(Cmd(1), headers={"Snodra-Response-Schema-Version": "1"})


# ---- the saga records both and the relay forwards them ---------------------------------------


@message_type("v.Started")
@dataclass
class Started:
    order_id: str


@message_type("v.Charge", version=3)
@dataclass
class Charge:
    order_id: str


@message_type("v.Charged", version=2)
@dataclass
class Charged:
    order_id: str


@message_type("v.Settled", version=5)
@dataclass
class Settled:
    order_id: str


class VersionedSaga:
    @saga_start("order_id")
    async def started(self, event: Started, ctx: SagaContext) -> None:
        ctx.send(Charge(event.order_id), reply=Charged)
        ctx.send(Charge(event.order_id + "-b"))
        ctx.send(Charge(event.order_id + "-c"), reply=Plain)
        ctx.publish(Settled(event.order_id))


async def test_a_saga_records_the_versions_and_the_relay_sends_them(hub: FakeHub) -> None:
    store = MemoryStore()
    events = MemoryEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False)
    app.saga("v.VersionedSaga")(VersionedSaga)
    handled: list[dict[str, str]] = []

    @app.command_handler
    async def charge(command: Charge) -> Charged:
        from snodra import current_message

        info = current_message()
        assert info is not None
        handled.append(dict(info.headers))
        return Charged(command.order_id)

    await app.start()
    await events.publish(
        _outgoing("snodra.events", "evt-1", "v.Started", b'{"orderId":"o-1"}', {EventHeaders.SCHEMA_VERSION: "1"})
    )
    await eventually(lambda: len(handled) == 3, 5.0)

    by_order = {h["idempotency-key"]: h for h in handled}
    assert len(by_order) == 3
    pairs = sorted((h[PAYLOAD_HEADER], h[RESPONSE_HEADER]) for h in handled)
    # reply=Charged: 3/2; no reply named, this instance handles Charge -> Charged: 3/2; reply=Plain: 3/1
    assert pairs == [("3", "1"), ("3", "2"), ("3", "2")]
    for h in handled:
        assert "saga-id" in h
        assert "idempotency-key" in h


async def test_a_saga_command_for_another_service_records_the_named_reply_version(hub: FakeHub) -> None:
    store = MemoryStore()
    events = MemoryEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False)
    app.saga("v.VersionedSaga")(VersionedSaga)
    await app.start()
    s = await acknowledged(hub)
    await app.ready(2.0)
    await events.publish(_outgoing("snodra.events", "evt-1", "v.Started", b'{"orderId":"o-1"}', {}))

    seen: dict[str, tuple[str, str]] = {}
    for _ in range(3):
        r = await s.recv_request(within=5.0)
        seen[r.headers.get("idempotency-key", "")] = _versions(r)
        await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=r.id, payload=b'{"orderId":"x"}')))
    assert sorted(seen.values()) == [("3", "1"), ("3", "1"), ("3", "2")]
    entries = [e for e in await _all_dispatch(store) if e.kind is Kind.COMMAND]
    assert sorted((e.headers[PAYLOAD_HEADER], e.headers[RESPONSE_HEADER]) for e in entries) == [
        ("3", "1"),
        ("3", "1"),
        ("3", "2"),
    ]


async def _all_dispatch(store: MemoryStore) -> list[SagaDispatchDocument]:
    return list(store._data.dispatch.rows.values())


def _outgoing(source: str, event_id: str, type_name: str, payload: bytes, extra: dict[str, str]) -> Any:
    from snodra import OutgoingEvent

    headers = {
        EventHeaders.ID: event_id,
        EventHeaders.TYPE: type_name,
        EventHeaders.CORRELATION_ID: "c-1",
        EventHeaders.SOURCE: "test",
    } | extra
    return OutgoingEvent(source=source, id=event_id, type_name=type_name, key=None, headers=headers, payload=payload)


def _entry(headers: dict[str, str], kind: Kind = Kind.COMMAND) -> SagaDispatchDocument:
    return SagaDispatchDocument(
        id="s-1:1000",
        saga_id="s-1",
        seq=1000,
        kind=kind,
        type_name="v.Charge",
        payload="{}",
        headers=headers,
        routing_key=None,
        created_at_ms=0,
    )


def test_the_relay_strips_the_stored_version_headers_and_forwards_the_recorded_ones() -> None:
    entry = _entry({"correlation-id": "c-9", PAYLOAD_HEADER: "3", RESPONSE_HEADER: "2", "traceparent": "bad"})
    headers = _command_headers(entry)
    assert PAYLOAD_HEADER not in headers
    assert RESPONSE_HEADER not in headers
    assert headers["correlationId"] == "c-9"
    assert _command_versions(entry) == RequestVersions(3, 2)


def test_an_entry_stored_before_the_versions_existed_reads_1_and_1() -> None:
    assert _command_versions(_entry({"correlation-id": "c-9"})) == RequestVersions(1, 1)


# ---- events ----------------------------------------------------------------------------------


async def test_a_published_event_carries_snodra_schema_version(hub: FakeHub) -> None:
    store = MemoryStore()
    events = RecordingEventStore()
    app = new_app(hub, store=store, event_store=events)
    await app.start()
    async with store.transaction():
        await app.events.publish(Fact(1))
        await app.events.publish(Quiet(2))
    await eventually(lambda: len(events.events) == 2, 5.0)
    published = {e.type_name: e.headers for e in events.events}
    assert published["v.Fact"][EventHeaders.SCHEMA_VERSION] == "2"
    assert published["v.Quiet"][EventHeaders.SCHEMA_VERSION] == "1", "always explicit, also for version 1"


async def test_a_saga_published_event_carries_the_version_the_saga_recorded(hub: FakeHub) -> None:
    store = MemoryStore()
    events = RecordingEventStore()
    app = new_app(hub, store=store, event_store=events)
    app.saga("v.VersionedSaga")(VersionedSaga)

    @app.command_handler
    async def charge(command: Charge) -> Charged:
        return Charged(command.order_id)

    await app.start()
    # The saga consumes its start event through the processors: a scripted subscription would be needed, so the saga is
    # driven through its runtime as the processors drive it.
    runtime = app._saga_runtime
    assert runtime is not None
    await runtime.process("v.Started", b'{"orderId":"o-1"}', {EventHeaders.CORRELATION_ID: "c-1"}, "evt-1")
    await eventually(lambda: any(e.type_name == "v.Settled" for e in events.events), 5.0)
    settled = next(e for e in events.events if e.type_name == "v.Settled")
    assert settled.headers[EventHeaders.SCHEMA_VERSION] == "5"


def test_the_seven_standard_names_stay_the_kits_list() -> None:
    assert EventHeaders.ALL == ("type", "id", "correlationId", "timestamp", "source", "userId", "traceparent")
    assert EventHeaders.SCHEMA_VERSION == "snodra-schema-version"
    assert EventHeaders.SCHEMA_VERSION not in EventHeaders.ALL


# ---- the consumer ----------------------------------------------------------------------------


def _fast(**changes: object) -> Timings:
    values: dict[str, object] = {
        "event_handler_backoff": 0.01,
        "event_resubscribe_min": 0.01,
        "event_resubscribe_max": 0.02,
        "event_resubscribe_stable": 0.05,
    }
    values.update(changes)
    return replace(SCALED, **values)  # type: ignore[arg-type]


async def _started(app: App, events: ScriptedEventStore) -> ScriptedSubscription:
    await app.start()
    await asyncio.wait_for(events.subscribed.wait(), 1.0)
    return events.subscriptions[0]


async def _acked(sub: ScriptedSubscription, count: int) -> None:
    await eventually(lambda: len(sub.acks) >= count)


def _fact_app(hub: FakeHub) -> tuple[App, MemoryStore, ScriptedEventStore, list[Fact]]:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, consumer_max_attempts=1, _timings=_fast())
    seen: list[Fact] = []

    @app.event_handler
    async def on_fact(event: Fact) -> None:
        seen.append(event)

    return app, store, events, seen


async def test_a_record_of_another_version_is_skipped_acknowledged_and_not_dead_lettered(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="snodra")
    app, store, events, seen = _fact_app(hub)
    sub = await _started(app, events)
    sub.deliver(delivery("v.Fact", "e-1", b'{"n":1}', position="0", headers={EventHeaders.SCHEMA_VERSION: "3"}))
    sub.deliver(delivery("v.Fact", "e-2", b'{"n":2}', position="1", headers={EventHeaders.SCHEMA_VERSION: "3"}))
    sub.deliver(delivery("v.Fact", "e-3", b'{"n":3}', position="2", headers={EventHeaders.SCHEMA_VERSION: "2"}))
    await _acked(sub, 3)
    assert seen == [Fact(3)], "only the registered version ran its handler"
    assert await store.dead_letters.list("default", 10) == []
    assert not await store.processed.exists("processor:default:e-1"), "a skipped record leaves no marker"
    consumer = processors_of(app).consumer("default")
    assert consumer.skipped_total == 2
    assert processors_of(app).statuses()[0].failed_total == 0
    messages = [r for r in caplog.records if "skip" in r.getMessage().lower()]
    assert sum(r.levelno == logging.DEBUG for r in messages) == 2, "a debug line per record"
    infos = [r for r in messages if r.levelno == logging.INFO]
    assert len(infos) == 1, "one info line for the first (processor, type, version)"
    assert "v.Fact" in infos[0].getMessage()
    assert "version 3" in infos[0].getMessage() or " 3" in infos[0].getMessage()


async def test_each_skipped_processor_type_and_version_logs_once_at_info(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="snodra")
    app, _store, events, _seen = _fact_app(hub)
    sub = await _started(app, events)
    for position, version in enumerate(["3", "3", "4", "3", "4"]):
        sub.deliver(
            delivery(
                "v.Fact",
                f"e-{position}",
                b'{"n":1}',
                position=str(position),
                headers={EventHeaders.SCHEMA_VERSION: version},
            )
        )
    await _acked(sub, 5)
    infos = [
        r.getMessage() for r in caplog.records if r.levelno == logging.INFO and "skips the records" in r.getMessage()
    ]
    assert len(infos) == 2


async def test_an_absent_version_header_reads_1(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, consumer_max_attempts=1, _timings=_fast())
    seen: list[Quiet] = []

    @app.event_handler
    async def on_quiet(event: Quiet) -> None:
        seen.append(event)

    sub = await _started(app, events)
    sub.deliver(delivery("v.Quiet", "e-1", b'{"n":1}'))
    sub.deliver(delivery("v.Quiet", "e-2", b'{"n":2}', position="1", headers={EventHeaders.SCHEMA_VERSION: "2"}))
    await _acked(sub, 2)
    assert seen == [Quiet(1)]
    assert processors_of(app).consumer("default").skipped_total == 1


@pytest.mark.parametrize("bad", ["0", "01", "-1", "abc", "", " 1", "4294967296", "1.5"])
async def test_a_malformed_version_header_is_an_invalid_record(hub: FakeHub, bad: str) -> None:
    app, store, events, seen = _fact_app(hub)
    sub = await _started(app, events)
    sub.deliver(delivery("v.Fact", "e-1", b'{"n":1}', headers={EventHeaders.SCHEMA_VERSION: bad}))
    await _acked(sub, 1)
    assert seen == []
    letters = await store.dead_letters.list("default", 10)
    assert [row.reason for row in letters] == [DeadLetterReason.INVALID]
    assert "snodra-schema-version" in letters[0].error.message


async def test_the_order_is_type_then_interest_then_version_then_payload(hub: FakeHub) -> None:
    app, store, events, seen = _fact_app(hub)
    sub = await _started(app, events)
    # a type nobody here handles: acknowledged whatever it holds, a malformed version included
    sub.deliver(delivery("v.Other", "e-1", b"[]", position="0", headers={EventHeaders.SCHEMA_VERSION: "garbage"}))
    # another version of a handled type: skipped before its payload is read
    sub.deliver(delivery("v.Fact", "e-2", b"[]", position="1", headers={EventHeaders.SCHEMA_VERSION: "9"}))
    # a malformed version: invalid, before the payload
    sub.deliver(delivery("v.Fact", "e-3", b'{"n":1}', position="2", headers={EventHeaders.SCHEMA_VERSION: "x"}))
    # the registered version with a payload that is no object: invalid
    sub.deliver(delivery("v.Fact", "e-4", b"[]", position="3", headers={EventHeaders.SCHEMA_VERSION: "2"}))
    await _acked(sub, 4)
    assert seen == []
    letters = sorted(await store.dead_letters.list("default", 10), key=lambda row: row.position)
    assert [(row.position, row.reason) for row in letters] == [
        ("2", DeadLetterReason.INVALID),
        ("3", DeadLetterReason.INVALID),
    ]
    assert "snodra-schema-version" in letters[0].error.message
    assert "payload" in letters[1].error.message


async def test_a_saga_in_the_default_processor_consumes_its_events_version(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, consumer_max_attempts=1, _timings=_fast())

    @message_type("v.SagaIn", version=2)
    @dataclass
    class SagaIn:
        order_id: str

    class OneSaga:
        @saga_start("order_id")
        async def started(self, event: SagaIn, ctx: SagaContext) -> None: ...

    app.saga("v.OneSaga")(OneSaga)
    sub = await _started(app, events)
    sub.deliver(
        delivery("v.SagaIn", "e-1", b'{"orderId":"o-1"}', position="0", headers={EventHeaders.SCHEMA_VERSION: "1"})
    )
    sub.deliver(
        delivery("v.SagaIn", "e-2", b'{"orderId":"o-2"}', position="1", headers={EventHeaders.SCHEMA_VERSION: "2"})
    )
    await _acked(sub, 2)
    assert await store.sagas.sagas.count_live_by_type() == {"v.OneSaga": 1}
    assert processors_of(app).consumer("default").skipped_total == 1


# ---- registration ----------------------------------------------------------------------------


async def test_two_handlers_of_one_event_type_in_one_processor_with_other_versions_fail_at_registration() -> None:
    hub = await FakeHub.start()
    try:
        app = new_app(hub)

        @app.event_handler
        async def two(event: Fact) -> None: ...

        with pytest.raises(InvalidContract) as e:

            @app.event_handler
            async def three(event: FactThree) -> None: ...

        assert "'v.Fact'" in str(e.value)
        assert "two" in str(e.value)
        assert "three" in str(e.value)
        assert "version 2" in str(e.value)
        assert "version 3" in str(e.value)

        @app.event_handler(processing_group="other")  # another processor consumes its own version
        async def other(event: FactThree) -> None: ...
    finally:
        await hub.stop()


# ---- dead-letter retries ---------------------------------------------------------------------


async def test_a_retried_letter_of_another_version_is_deleted_as_skipped_and_runs_no_handler(hub: FakeHub) -> None:
    app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore())
    store = MemoryStore()
    ran: list[Fact] = []

    @app.event_handler
    async def on_fact(event: Fact) -> None:
        ran.append(event)

    admin = DeadLetters("collection", store, app._events, app._codec, {"default"}, lambda: 1_793_700_000_000)
    other = replace(
        dead_letter("1", event_type="v.Fact", payload=b'{"n":1}'),
        headers={"type": "v.Fact", "id": "e-1", EventHeaders.SCHEMA_VERSION: "9"},
    )
    same = replace(
        dead_letter("2", event_type="v.Fact", payload=b'{"n":2}', key="k2"),
        headers={"type": "v.Fact", "id": "e-2", EventHeaders.SCHEMA_VERSION: "2"},
    )
    absent = replace(dead_letter("3", event_type="v.Fact", payload=b'{"n":3}', key="k3"))
    bad = replace(
        dead_letter("4", event_type="v.Fact", payload=b'{"n":4}', key="k4"),
        headers={"type": "v.Fact", "id": "e-4", EventHeaders.SCHEMA_VERSION: "x"},
    )
    for letter in (other, same, absent, bad):
        await store.dead_letters.park(letter)

    skipped = await admin.retry(other.id)
    assert skipped.result == "Skipped"
    assert skipped.detail == "letter is version 9, the processor consumes version 2"
    assert ran == []
    assert await store.dead_letters.get(other.id) is None, "the letter is deleted"
    assert not await store.processed.exists("processor:default:e-1"), "no marker"
    assert admin.skipped_versions == 1

    assert (await admin.retry(same.id)).result == "Retried"
    assert ran == [Fact(2)]
    assert (await admin.retry(absent.id)).result == "Skipped", "an absent header reads 1, the processor consumes 2"
    assert (await admin.retry(bad.id)).result == "NotRetriable"
    assert await store.dead_letters.get(bad.id) is not None, "a malformed letter stays"


async def test_retry_all_counts_the_other_versions_as_skipped(hub: FakeHub) -> None:
    app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore())
    store = MemoryStore()

    @app.event_handler
    async def on_fact(event: Fact) -> None: ...

    admin = DeadLetters("collection", store, app._events, app._codec, {"default"}, lambda: 1_793_700_000_000)
    for position, version in (("1", "9"), ("2", "2"), ("3", "8")):
        await store.dead_letters.park(
            replace(
                dead_letter(position, event_type="v.Fact", payload=b'{"n":1}', key=f"k{position}"),
                headers={"type": "v.Fact", "id": f"e-{position}", EventHeaders.SCHEMA_VERSION: version},
            )
        )
    outcome = await admin.retry_all("default")
    assert (outcome.retried, outcome.failed, outcome.blocked, outcome.skipped) == (1, 0, 0, 2)
    assert await store.dead_letters.list("default", 10) == []


async def test_the_control_plane_answers_a_skipped_retry_as_skipped(hub: FakeHub) -> None:
    store = MemoryStore()
    events = MemoryEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False)

    @app.event_handler
    async def on_fact(event: Fact) -> None:
        raise AssertionError("a letter of another version never runs a handler")

    await app.start()
    s = await acknowledged(hub)
    letter = replace(
        dead_letter("1", event_type="v.Fact", payload=b'{"n":1}'),
        headers={"type": "v.Fact", "id": "e-1", EventHeaders.SCHEMA_VERSION: "9"},
    )
    await store.dead_letters.park(letter)
    request = hub_pb2.ControlRequest(
        control_id="r-1", processor="default", dead_letter_retry=hub_pb2.DeadLetterRetry(letter_id=letter.id)
    )
    await s.send(hub_pb2.ServerMessage(control=request))
    outcome = (await s.recv_control_reply()).retry
    assert outcome.result == "Skipped", "the hub names the outcome"
    assert outcome.detail == "letter is version 9, the processor consumes version 2"
    assert await store.dead_letters.get(letter.id) is None
