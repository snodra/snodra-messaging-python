"""Tests of the telemetry interface and its integration with App."""

from __future__ import annotations

import asyncio
import contextlib
import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

import pytest
import snodra
from eventhelpers import (
    Clock,
    RecordingEventStore,
    ScriptedEventStore,
    ScriptedSubscription,
    assigned,
    delivery,
    outbox_entry,
)
from eventhelpers import OrderPlaced as Placed
from fakehub import FakeHub, ack, hub_error
from helpers import SCALED, TokenAnswer, eventually, new_app, next_reply, processors_of, start_app
from snodra import (
    Capability,
    Gauges,
    JsonCodec,
    MemoryStore,
    NoTelemetry,
    ProcessorGauges,
    RetryPolicy,
    TokenFile,
    message_type,
)
from snodra._credentials import ClientCredentialsSource, TokenError
from snodra._errors import HubError, error_from_wire
from snodra._eventstore import EventHeaders, Failed, OutgoingEvent, Rejected, SegmentStatus
from snodra._hubpb import hub_pb2
from snodra._outbox import OutboxCount, OutboxRelay, OutboxSettings
from snodra._status import processor_gauges
from snodra._store import AppendListener, OutboxEntry, OutboxStore, Tx
from snodra._telemetry import request_outcome
from snodra._timings import Timings


def coded(code: int) -> HubError:
    return error_from_wire(hub_pb2.Error(code=code), "x.Y")  # type: ignore[arg-type]


def test_request_outcome_labels() -> None:
    cases = {
        "ok": None,
        "no_handler": coded(1),
        "timeout": coded(2),
        "handler_disconnected": coded(3),
        "handler_error": coded(4),
        "denied": coded(5),
        "invalid_request": coded(6),
        "resource_exhausted": coded(8),
        "cancelled": coded(9),
        "unavailable": snodra.OutcomeUnknown("x"),
        "error": RuntimeError("x"),
    }
    for want, exc in cases.items():
        assert request_outcome(exc) == want
    assert request_outcome(coded(7)) == "denied"
    assert request_outcome(snodra.NeverSent("x")) == "unavailable"
    assert request_outcome(asyncio.CancelledError()) is None


@message_type("orders.PlaceOrder")
@dataclass
class PlaceOrder:
    order_id: str


@message_type("orders.OrderPlaced")
@dataclass
class OrderPlaced:
    order_id: str


@message_type("orders.GetOrder")
@dataclass
class GetOrder:
    order_id: str


@dataclass
class RequestRecord:
    kind: str
    type_: str
    outcome: str
    seconds: float


class TelemetryRecorder(NoTelemetry):
    def __init__(self) -> None:
        self.requests: list[RequestRecord] = []
        self.token_fetches: list[str] = []
        self.certificate_rotations: int = 0
        self.credentials_refreshes: int = 0
        self.gauge_reader: Any = None
        self.injected: list[dict[str, str]] = []
        self.inject_callback: Any = None
        self.published: list[str] = []
        self.consumed: list[tuple[str, str, str]] = []
        self.handled: list[tuple[str, str, float]] = []

    def outbox_published(self, outcome: str) -> None:
        self.published.append(outcome)

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        self.consumed.append((processor, type_, outcome))

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        self.handled.append((processor, type_, seconds))

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        self.requests.append(RequestRecord(kind, type_, outcome, seconds))

    def token_fetched(self, result: str) -> None:
        self.token_fetches.append(result)

    def certificate_rotated(self) -> None:
        self.certificate_rotations += 1

    def credentials_refresh_sent(self) -> None:
        self.credentials_refreshes += 1

    def observe_gauges(self, read: Any) -> None:
        self.gauge_reader = read

    def inject(self, headers: dict[str, str]) -> None:
        self.injected.append(dict(headers))
        if self.inject_callback:
            self.inject_callback(headers)


async def test_one_request_record_per_call(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app = await start_app(hub, telemetry=rec)
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))

    # Send a request with retry policy; first two attempts get error, third succeeds
    policy = RetryPolicy(max_attempts=3, initial_backoff=0.01)

    async def answer() -> None:
        # First attempt -> RESOURCE_EXHAUSTED
        m1 = await s.recv_request()
        await s.send(hub_error(m1.id, 8, "busy"))
        # Second attempt -> RESOURCE_EXHAUSTED
        m2 = await s.recv_request()
        await s.send(hub_error(m2.id, 8, "busy"))
        # Third attempt -> Success
        m3 = await s.recv_request()
        await s.send(
            hub_pb2.ServerMessage(
                reply=hub_pb2.Reply(
                    request_id=m3.id,
                    payload=JsonCodec().encode(OrderPlaced("o-1")),
                )
            )
        )

    task = asyncio.create_task(answer())
    result = await app.send(PlaceOrder("o-1"), OrderPlaced, retry=policy)
    await task
    assert result == OrderPlaced("o-1")

    # Retried twice, recorded once
    assert len(rec.requests) == 1
    r = rec.requests[0]
    assert r.kind == "command"
    assert r.type_ == "orders.PlaceOrder"
    assert r.outcome == "ok"
    assert r.seconds > 0


async def test_token_fetches_are_counted(hub: FakeHub, token_endpoint: Any) -> None:
    rec = TelemetryRecorder()
    token_endpoint.script = [TokenAnswer(status=200, token="jwt-1")]
    creds = snodra.ClientCredentials(token_url=token_endpoint.url, client_id="orders-service", client_secret="sec")

    # App start fetches token and calls token_fetched("ok")
    await start_app(hub, credentials=creds, telemetry=rec)
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))
    assert "ok" in rec.token_fetches

    # Test all 5 results through ClientCredentialsSource wired to rec.token_fetched
    source = ClientCredentialsSource(creds, timeout=0.5, on_token_fetched=rec.token_fetched)

    # 1. ok
    token_endpoint.script = [TokenAnswer(status=200, token="jwt-2")]
    tok = await source.token()
    assert tok.value == "jwt-2"
    assert rec.token_fetches.count("ok") == 2

    # 2. http_error (500)
    token_endpoint.script = [TokenAnswer(status=500, body=b"internal error")]
    with pytest.raises(TokenError):
        await source.token()
    assert "http_error" in rec.token_fetches

    # 3. oauth_error ({"error": "invalid_client"})
    token_endpoint.script = [TokenAnswer(status=401, error="invalid_client")]
    with pytest.raises(TokenError):
        await source.token()
    assert "oauth_error" in rec.token_fetches

    # 4. bad_response (no access_token)
    token_endpoint.script = [TokenAnswer(status=200, body=b"{}")]
    with pytest.raises(TokenError):
        await source.token()
    assert "bad_response" in rec.token_fetches

    # 5. io_error (refused connection)
    bad_creds = snodra.ClientCredentials(
        token_url="http://127.0.0.1:1/token", client_id="orders-service", client_secret="sec"
    )
    bad_source = ClientCredentialsSource(bad_creds, timeout=0.5, on_token_fetched=rec.token_fetched)
    with pytest.raises(TokenError):
        await bad_source.token()
    assert "io_error" in rec.token_fetches


async def test_gauges_read_the_live_state(hub: FakeHub, hub2: FakeHub) -> None:
    rec = TelemetryRecorder()
    app = new_app([hub, hub2], telemetry=rec)

    started_handler = asyncio.Event()
    release_handler = asyncio.Event()

    @app.command_handler
    async def place_order(cmd: PlaceOrder) -> None:
        started_handler.set()
        await release_handler.wait()

    await app.start()
    s1 = await hub.next_stream()
    await s1.recv_register()
    await s1.ack(ack("hub-1"))

    s2 = await hub2.next_stream()
    await s2.recv_register()
    await s2.ack(ack("hub-2"))

    assert rec.gauge_reader is not None
    await eventually(lambda: rec.gauge_reader().connected_hubs == 2)

    # Before any handler runs: connected_hubs 2, handlers_in_flight 0
    g0 = rec.gauge_reader()
    assert g0.connected_hubs == 2
    assert g0.handlers_in_flight == 0

    # observe_gauges may call app.hub_ids() without a deadlock
    ids = app.hub_ids()
    assert sorted(ids) == ["hub-1", "hub-2"]

    # Send request to trigger handler
    await s1.send(
        hub_pb2.ServerMessage(
            request=hub_pb2.Request(
                id="req-1",
                kind=hub_pb2.COMMAND,
                type="orders.PlaceOrder",
                payload=JsonCodec().encode(PlaceOrder("o-1")),
            )
        )
    )
    await started_handler.wait()

    # While one handler sleeps: handlers_in_flight 1, connected_hubs 2
    g1 = rec.gauge_reader()
    assert g1.connected_hubs == 2
    assert g1.handlers_in_flight == 1

    # Release handler
    release_handler.set()
    await next_reply(s1)

    # After shutdown: read() returns zeros; a start() racing shutdown() registers nothing after stop
    await app.shutdown()
    g2 = rec.gauge_reader()
    assert g2.connected_hubs == 0
    assert g2.handlers_in_flight == 0

    rec2 = TelemetryRecorder()
    app_racing = new_app(hub, telemetry=rec2)
    await app_racing.shutdown()
    # start() after shutdown raises RuntimeError and does not call observe_gauges
    with pytest.raises(RuntimeError):
        await app_racing.start()
    assert rec2.gauge_reader is None


async def test_inject_may_replace_the_forwarded_traceparent(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    parent_id = "00f067aa0ba902b7"
    incoming_tp = f"00-{trace_id}-{parent_id}-01"

    app = new_app(hub, telemetry=rec)

    # Handler receives a request and sends an outbound command
    child_span_id = "1122334455667788"
    valid_child_tp = f"00-{trace_id}-{child_span_id}-01"

    sent_headers: dict[str, str] = {}

    @app.command_handler
    async def place_order(cmd: PlaceOrder) -> None:
        # Outbound call
        await app.send(GetOrder("o-1"), None)

    await app.start()
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))

    # Test 1: inject replaces the traceparent with a valid child traceparent
    def inject_valid(headers: dict[str, str]) -> None:
        headers["traceparent"] = valid_child_tp
        headers["tracestate"] = "v=1"

    rec.inject_callback = inject_valid

    # Send incoming request to handler
    await s.send(
        hub_pb2.ServerMessage(
            request=hub_pb2.Request(
                id="req-in",
                kind=hub_pb2.COMMAND,
                type="orders.PlaceOrder",
                payload=JsonCodec().encode(PlaceOrder("o-1")),
                headers={"traceparent": incoming_tp},
            )
        )
    )
    m = await s.recv_request()
    assert m.type == "orders.GetOrder"
    sent_headers.update(dict(m.headers))
    await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=m.id, payload=b"{}")))

    reply = await next_reply(s)
    assert reply.request_id == "req-in"

    # Valid child traceparent traveled
    assert sent_headers["traceparent"] == valid_child_tp
    assert sent_headers["tracestate"] == "v=1"

    # Test 2: an invalid injected traceparent is dropped, original kept
    sent_headers.clear()

    def inject_invalid(headers: dict[str, str]) -> None:
        headers["traceparent"] = "invalid-traceparent"

    rec.inject_callback = inject_invalid

    await s.send(
        hub_pb2.ServerMessage(
            request=hub_pb2.Request(
                id="req-in-2",
                kind=hub_pb2.COMMAND,
                type="orders.PlaceOrder",
                payload=JsonCodec().encode(PlaceOrder("o-1")),
                headers={"traceparent": incoming_tp},
            )
        )
    )
    m2 = await s.recv_request()
    assert m2.type == "orders.GetOrder"
    sent_headers.update(dict(m2.headers))
    await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=m2.id, payload=b"{}")))

    reply2 = await next_reply(s)
    assert reply2.request_id == "req-in-2"

    # Invalid was dropped, incoming traceparent was forwarded
    assert sent_headers["traceparent"] == incoming_tp


async def test_certificate_rotation_is_counted(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app = new_app(hub, telemetry=rec)
    # First certificate presented: not counted as rotation
    app._cert_presented("fp-1")
    assert rec.certificate_rotations == 0

    # Renewed certificate presented: counted as 1 rotation
    app._cert_presented("fp-2")
    assert rec.certificate_rotations == 1

    # A second hub rolls over to it (same fingerprint): not counted again
    app._cert_presented("fp-2")
    assert rec.certificate_rotations == 1

    # An older pair is presented (reconnect with old): not counted
    app._cert_presented("fp-1")
    assert rec.certificate_rotations == 1

    # A third renewed pair is presented: counted as second rotation
    app._cert_presented("fp-3")
    assert rec.certificate_rotations == 2


async def test_credentials_refreshes_are_counted(hub: FakeHub, tmp_path: Path) -> None:
    rec = TelemetryRecorder()
    file = tmp_path / "hub-token"
    file.write_text("token-initial\n")

    await start_app(hub, credentials=TokenFile(str(file)), telemetry=rec)
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1", interval_ms=100))

    assert rec.credentials_refreshes == 0

    # Modify token file
    file.write_text("token-renewed\n")
    c = await s.recv_credentials(within=2.0)
    assert c.token == "token-renewed"

    await eventually(lambda: rec.credentials_refreshes == 1)
    assert rec.credentials_refreshes == 1


class BuggyTelemetry(NoTelemetry):
    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        raise RuntimeError("boom: request_done")

    def token_fetched(self, result: str) -> None:
        raise RuntimeError("boom: token_fetched")

    def certificate_rotated(self) -> None:
        raise RuntimeError("boom: certificate_rotated")

    def credentials_refresh_sent(self) -> None:
        raise RuntimeError("boom: credentials_refresh_sent")

    def observe_gauges(self, read: Any) -> None:
        raise RuntimeError("boom: observe_gauges")

    def inject(self, headers: dict[str, str]) -> None:
        raise RuntimeError("boom: inject")

    def handling(self, h: Any) -> Any:
        class BuggyContext:
            def __enter__(self) -> None:
                raise RuntimeError("boom: __enter__")

            def __exit__(self, *args: Any) -> None:
                raise RuntimeError("boom: __exit__")

        return BuggyContext()


async def test_buggy_telemetry_does_not_crash(hub: FakeHub, token_endpoint: Any) -> None:
    token_endpoint.script = [TokenAnswer(status=200, token="jwt-1")]
    creds = snodra.ClientCredentials(token_url=token_endpoint.url, client_id="orders-service", client_secret="sec")

    telemetry = BuggyTelemetry()
    app = new_app(hub, credentials=creds, telemetry=telemetry)

    @app.command_handler
    async def place_order(cmd: PlaceOrder) -> OrderPlaced:
        # Outbound call within handler
        await app.send(GetOrder("o-out"), None)
        return OrderPlaced("o-1")

    # 1. start() must not crash even if observe_gauges raises
    await app.start()
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))

    # 2. certificate_rotated must not crash
    app._cert_presented("fp-1")
    app._cert_presented("fp-2")  # triggers certificate_rotated() which raises

    # 3. Request dispatch must not crash even if handling.__enter__ / __exit__ raises
    await s.send(
        hub_pb2.ServerMessage(
            request=hub_pb2.Request(
                id="req-buggy",
                kind=hub_pb2.COMMAND,
                type="orders.PlaceOrder",
                payload=JsonCodec().encode(PlaceOrder("o-1")),
            )
        )
    )

    # Answering the outbound send from handler (inject raises, request_done raises)
    m = await s.recv_request()
    assert m.type == "orders.GetOrder"
    await s.send(hub_pb2.ServerMessage(reply=hub_pb2.Reply(request_id=m.id, payload=b"{}")))

    # Reply arrives back to hub from handler
    reply = await next_reply(s)
    assert reply.request_id == "req-buggy"
    assert JsonCodec().decode(reply.payload, OrderPlaced) == OrderPlaced("o-1")


# ---- outbox, event and processor metrics ---------------------------------------------------------------------------


def _relay_settings(*, max_attempts: int = 5) -> OutboxSettings:
    return OutboxSettings(
        source="snodra.events",
        service="orders-service",
        poll_interval=0.01,
        batch_size=10,
        max_attempts=max_attempts,
        lease=60.0,
    )


def _event_timings(**changes: object) -> Timings:
    values: dict[str, object] = {
        "event_handler_backoff": 0.01,
        "event_resubscribe_min": 0.01,
        "event_resubscribe_max": 0.02,
        "event_resubscribe_stable": 0.05,
        "gauge_sample": 0.02,
    }
    values.update(changes)
    return replace(SCALED, **values)  # type: ignore[arg-type]


class CountingOutbox:
    """An outbox that counts the queries of the outbox gauges (``pending`` and ``oldest_pending``)."""

    def __init__(self, inner: OutboxStore) -> None:
        self._inner = inner
        self.counts = 0

    async def append(self, entry: OutboxEntry, *, tx: Tx | None = None) -> None:
        await self._inner.append(entry, tx=tx)

    async def append_now(self, entry: OutboxEntry) -> None:
        await self._inner.append_now(entry)

    async def claim(self, owner: str, lease: float, limit: int) -> list[OutboxEntry]:
        return await self._inner.claim(owner, lease, limit)

    async def mark_sent(self, ids: Sequence[str]) -> None:
        await self._inner.mark_sent(ids)

    async def mark_attempt_failed(self, entry_id: str, error: str) -> None:
        await self._inner.mark_attempt_failed(entry_id, error)

    async def mark_failed(self, entry_id: str, error: str) -> None:
        await self._inner.mark_failed(entry_id, error)

    async def purge(self, sent_before_ms: int) -> int:
        return await self._inner.purge(sent_before_ms)

    async def pending(self) -> int:
        self.counts += 1
        return await self._inner.pending()

    def on_append(self, wake: Callable[[], None]) -> AppendListener:
        return self._inner.on_append(wake)

    async def oldest_pending(self) -> int | None:
        self.counts += 1
        return await self._inner.oldest_pending()


def _refuse(event: OutgoingEvent) -> None:
    raise Failed("the broker is down")


async def _refuse_async(event: OutgoingEvent) -> None:
    raise Failed("the broker is down")


async def _subscribed(app: snodra.App, events: ScriptedEventStore, count: int = 1) -> list[ScriptedSubscription]:
    await app.start()
    await eventually(lambda: len(events.subscriptions) >= count)
    return events.subscriptions


async def _acked(sub: ScriptedSubscription, count: int = 1) -> None:
    await eventually(lambda: len(sub.acks) >= count)


def _event_app(
    hub: FakeHub, rec: TelemetryRecorder, **settings: Any
) -> tuple[snodra.App, MemoryStore, ScriptedEventStore]:
    store = MemoryStore()
    events = ScriptedEventStore()
    values: dict[str, Any] = {"outbox_enabled": False, "consumer_max_attempts": 1, "_timings": _event_timings()}
    values.update(settings)
    app = new_app(hub, store=store, event_store=events, telemetry=rec, **values)
    return app, store, events


async def test_a_published_entry_is_counted_ok_and_a_failed_send_failed() -> None:
    store = MemoryStore()
    events = RecordingEventStore()
    events.failures.extend([None, Failed("the broker is down"), Rejected("too large")])
    rec = TelemetryRecorder()
    relay = OutboxRelay(store.outbox, events, _relay_settings(), telemetry=rec)
    for number in (1, 2):
        await store.outbox.append(outbox_entry(number))

    assert await relay.relay_once() == 1
    assert rec.published == ["ok", "failed"], "one count per send attempt; the failure ends the batch"
    assert await relay.relay_once() == 0
    assert rec.published == ["ok", "failed", "failed"], "a rejected send is a failed attempt too"
    assert await store.outbox.pending() == 0


async def test_a_send_without_an_answer_and_a_send_cut_by_shutdown_count_failed() -> None:
    store = MemoryStore()
    events = RecordingEventStore()
    events.block = asyncio.Event()
    rec = TelemetryRecorder()
    relay = OutboxRelay(store.outbox, events, _relay_settings(), telemetry=rec, send_timeout=0.05)
    await store.outbox.append(outbox_entry(1))
    assert await relay.relay_once() == 0
    assert rec.published == ["failed"]

    store = MemoryStore()
    await store.outbox.append(outbox_entry(2))
    relay = OutboxRelay(store.outbox, events, _relay_settings(), telemetry=rec)
    events.published.clear()
    task = relay.start()
    await asyncio.wait_for(events.published.wait(), 1.0)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert rec.published == ["failed", "failed"]


async def _relay_counting(asks: bool, clock: Clock) -> tuple[OutboxRelay, CountingOutbox]:
    """Runs a relay whose sends all fail (the two entries stay pending) for a telemetry that asks or not."""
    store = MemoryStore()
    outbox = CountingOutbox(store.outbox)
    events = RecordingEventStore()
    events.on_publish = _refuse
    rec = TelemetryRecorder()
    rec.counts_outbox = asks
    relay = OutboxRelay(
        outbox, events, _relay_settings(max_attempts=1000), telemetry=rec, clock=clock, count_interval=0.01
    )
    await outbox.append(outbox_entry(1, created_at_ms=clock.now_ms - 3000))
    await outbox.append(outbox_entry(2, created_at_ms=clock.now_ms - 1000))
    task = relay.start()
    try:
        await eventually(lambda: events.attempts >= 3)
        if asks:
            await eventually(lambda: relay.outbox_count is not None)
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    return relay, outbox


async def test_the_relay_counts_the_outbox_only_for_a_telemetry_that_asks() -> None:
    clock = Clock()
    relay, outbox = await _relay_counting(False, clock)
    assert relay.outbox_count is None
    assert outbox.counts == 0, "a telemetry that does not ask never makes the relay query the outbox"

    relay, outbox = await _relay_counting(True, clock)
    assert relay.outbox_count == OutboxCount(pending=2, oldest_ms=clock.now_ms - 3000)
    assert outbox.counts >= 2


async def test_gauges_carry_the_outbox_and_every_processor(hub: FakeHub) -> None:
    clock = Clock()
    store = MemoryStore()
    outbox = CountingOutbox(store.outbox)
    store.outbox = outbox
    events = ScriptedEventStore()
    rec = TelemetryRecorder()
    rec.counts_outbox = True
    app = new_app(hub, store=store, event_store=events, telemetry=rec, _clock=clock, _timings=_event_timings())

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        pass

    @app.event_handler(processor="billing")
    async def bill(event: Placed) -> None:
        pass

    await outbox.append(outbox_entry(1, created_at_ms=clock.now_ms - 3000))
    await outbox.append(outbox_entry(2, created_at_ms=clock.now_ms - 1000))
    subs = await _subscribed(app, events, 2)
    by_processor = {spec.name.rsplit(".", 1)[-1]: sub for spec, sub in zip(events.specs, subs, strict=True)}
    default = by_processor["default"]
    default.segments = lambda: [SegmentStatus("0", lag=4), SegmentStatus("1")]  # type: ignore[method-assign]
    default.queue.put_nowait(assigned("0", "1"))

    def ready() -> bool:
        g: Gauges = rec.gauge_reader()
        return g.outbox_counted and any(p.state == "running" for p in g.processors)

    await eventually(ready)
    g: Gauges = rec.gauge_reader()
    assert (g.outbox_pending, g.outbox_oldest_age) == (2, 3.0)
    assert sorted(g.processors, key=lambda p: p.processor) == [
        ProcessorGauges(processor="billing", state="starting", lag={}, dead_letters=0),
        ProcessorGauges(processor="default", state="running", lag={"0": 4, "1": -1}, dead_letters=0),
    ]

    counted = outbox.counts
    for _ in range(20):
        rec.gauge_reader()
    assert outbox.counts == counted, "reading the gauges never queries a store"


async def test_an_app_whose_telemetry_does_not_ask_never_counts_the_outbox(hub: FakeHub) -> None:
    store = MemoryStore()
    outbox = CountingOutbox(store.outbox)
    store.outbox = outbox
    events = ScriptedEventStore()
    events.publish = _refuse_async  # type: ignore[method-assign]
    rec = TelemetryRecorder()
    app = new_app(
        hub, store=store, event_store=events, telemetry=rec, outbox_poll_interval=0.01, _timings=_event_timings()
    )

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        pass

    await outbox.append(outbox_entry(1))
    await _subscribed(app, events)
    await eventually(lambda: len(rec.published) >= 3)
    assert outbox.counts == 0
    assert rec.gauge_reader().outbox_counted is False


async def test_a_handled_event_is_counted_and_timed(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app, _, events = _event_app(hub, rec)

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        await asyncio.sleep(0.02)

    (sub,) = await _subscribed(app, events)
    sub.deliver(delivery())
    await _acked(sub)
    assert rec.consumed == [("default", "orders.OrderPlaced", "handled")]
    ((processor, type_, seconds),) = rec.handled
    assert (processor, type_) == ("default", "orders.OrderPlaced")
    assert 0.02 <= seconds < 5.0


async def test_a_duplicate_a_skipped_version_a_failure_and_a_parked_record_are_counted(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app, _, events = _event_app(hub, rec)

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        if event.order_id == "bad":
            raise RuntimeError("boom")

    (sub,) = await _subscribed(app, events)
    sub.deliver(delivery(event_id="e-1", position="0"))
    sub.deliver(delivery(event_id="e-1", position="1"))  # the marker exists
    sub.deliver(delivery(event_id="e-2", position="2", headers={EventHeaders.SCHEMA_VERSION: "2"}))
    sub.deliver(delivery(event_id="e-3", position="3", payload=b'{"orderId":"bad"}'))
    sub.deliver(delivery(event_id="e-4", position="4", payload=b"[]"))  # invalid: not a JSON object
    sub.deliver(delivery(event_id="e-3", position="3", payload=b'{"orderId":"bad"}'))  # its letter exists
    await _acked(sub, 6)
    placed = "orders.OrderPlaced"
    assert rec.consumed == [
        ("default", placed, "handled"),
        ("default", placed, "duplicate"),
        ("default", placed, "skipped"),
        ("default", placed, "parked"),
        ("default", placed, "parked"),
        ("default", placed, "duplicate"),
    ]
    assert [(p, t) for p, t, _ in rec.handled] == [("default", placed)] * 4, (
        "every attempt of stage 1 is timed, the one that found the marker too; a skipped or invalid record is not"
    )

    logged = TelemetryRecorder()
    app_log, _, events_log = _event_app(hub, logged, dead_letter_mode="log", consumer_max_attempts=2)

    @app_log.event_handler
    async def failing(event: Placed) -> None:
        raise RuntimeError("boom")

    (sub_log,) = await _subscribed(app_log, events_log)
    sub_log.deliver(delivery(event_id="e-5", position="0"))
    sub_log.deliver(delivery(event_id="e-6", position="1", payload=b"[]"))
    await _acked(sub_log, 2)
    assert logged.consumed == [("default", placed, "failed"), ("default", placed, "failed")]
    assert len(logged.handled) == 2, "both attempts are timed"


async def test_an_unhandled_type_is_counted_as_other(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app, _, events = _event_app(hub, rec)

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        pass

    (sub,) = await _subscribed(app, events)
    sub.deliver(delivery(type_="orders.SomethingElse", event_id="e-1", position="0"))
    sub.deliver(delivery(type_=None, event_id="e-2", position="1"))
    sub.deliver(delivery(type_="  ", event_id="e-3", position="2"))
    await _acked(sub, 3)
    assert rec.consumed == [
        ("default", "other", "skipped"),
        ("default", "other", "parked"),
        ("default", "other", "parked"),
    ]
    assert rec.handled == []


async def test_a_record_whose_dead_letter_failed_counts_once_on_its_redelivery(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app, _, events = _event_app(hub, rec, dead_letter_mode="event-store")
    events.capabilities = frozenset({Capability.REPLAY, Capability.NATIVE_DEAD_LETTER})
    publishes: list[OutgoingEvent] = []

    async def publish(event: OutgoingEvent) -> None:
        publishes.append(event)
        if len(publishes) == 1:
            raise Failed("the dead-letter source is down")

    events.publish = publish  # type: ignore[method-assign]

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        raise RuntimeError("boom")

    (sub,) = await _subscribed(app, events)
    sub.deliver(delivery())
    await eventually(lambda: len(sub.redeliveries) == 1)
    assert rec.consumed == [], "a record left for its redelivery counts nothing yet"
    sub.deliver(delivery())
    await _acked(sub)
    assert rec.consumed == [("default", "orders.OrderPlaced", "parked")]
    assert len(rec.handled) == 1, "the redelivery runs the dead-letter work, not the handlers"


async def test_every_processor_state_reaches_the_gauges(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app, _, events = _event_app(hub, rec, dead_letter_mode="log")

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        raise RuntimeError("boom")

    def state() -> str | None:
        processors = rec.gauge_reader().processors
        return processors[0].state if processors else None

    (sub,) = await _subscribed(app, events)
    await eventually(lambda: state() == "starting")
    sub.queue.put_nowait(assigned("0"))
    await eventually(lambda: state() == "running")
    await processors_of(app).pause("default")
    await eventually(lambda: state() == "paused")
    await processors_of(app).resume("default")
    await eventually(lambda: state() == "running")
    sub.deliver(delivery())
    await _acked(sub)
    await eventually(lambda: state() == "failing")
    await processors_of(app).stop()  # no control poll starts it again
    await processors_of(app).set_running("default", False)
    await eventually(lambda: state() == "stopped")


async def test_a_raising_telemetry_does_not_stop_the_events(hub: FakeHub) -> None:
    class Raising(NoTelemetry):
        @property
        def counts_outbox(self) -> bool:  # type: ignore[override]
            raise RuntimeError("boom: counts_outbox")

        def outbox_published(self, outcome: str) -> None:
            raise RuntimeError("boom: outbox_published")

        def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
            raise RuntimeError("boom: event_consumed")

        def event_handled(self, processor: str, type_: str, seconds: float) -> None:
            raise RuntimeError("boom: event_handled")

    store = MemoryStore()
    events = ScriptedEventStore()
    sent: list[OutgoingEvent] = []

    async def publish(event: OutgoingEvent) -> None:
        sent.append(event)

    events.publish = publish  # type: ignore[method-assign]
    app = new_app(hub, store=store, event_store=events, telemetry=Raising(), _timings=_event_timings())

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        pass

    await store.outbox.append(outbox_entry(1))
    (sub,) = await _subscribed(app, events)
    sub.deliver(delivery())
    await _acked(sub)
    await eventually(lambda: len(sent) == 1)


def test_the_processor_gauges_name_each_state() -> None:
    states = {
        hub_pb2.PROCESSOR_STARTING: "starting",
        hub_pb2.PROCESSOR_RUNNING: "running",
        hub_pb2.PROCESSOR_PAUSED: "paused",
        hub_pb2.PROCESSOR_FAILING: "failing",
        hub_pb2.PROCESSOR_STOPPED: "stopped",
    }
    for value, label in states.items():
        status = hub_pb2.ProcessorStatus(
            name="default",
            state=value,
            dead_letters=3,
            segments=[hub_pb2.SegmentStatus(segment="0", lag=7), hub_pb2.SegmentStatus(segment="1", lag=-1)],
        )
        assert processor_gauges(status) == ProcessorGauges(
            processor="default", state=label, lag={"0": 7, "1": -1}, dead_letters=3
        )


class OldShapeTelemetry:
    """A telemetry written before the event hooks: it implements the hub-client hooks only, without NoTelemetry."""

    def __init__(self) -> None:
        self.requests = 0

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        self.requests += 1

    def token_fetched(self, result: str) -> None:
        pass

    def certificate_rotated(self) -> None:
        pass

    def credentials_refresh_sent(self) -> None:
        pass

    def observe_gauges(self, read: Any) -> None:
        pass

    def handling(self, h: Any) -> Any:
        return contextlib.nullcontext()

    def inject(self, headers: dict[str, str]) -> None:
        pass


async def test_a_telemetry_without_the_event_hooks_is_warned_about_once(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger="snodra.telemetry")
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(
        hub,
        store=store,
        event_store=events,
        telemetry=OldShapeTelemetry(),  # type: ignore[arg-type]
        outbox_enabled=False,
        _timings=_event_timings(),
    )

    @app.event_handler
    async def on_placed(event: Placed) -> None:
        pass

    (sub,) = await _subscribed(app, events)
    for position in range(5):
        sub.deliver(delivery(event_id=f"e-{position}", position=str(position)))
    await _acked(sub, 5)
    warnings = [r for r in caplog.records if r.name == "snodra.telemetry"]
    assert sorted(r.getMessage() for r in warnings) == [
        "the telemetry OldShapeTelemetry has no event_consumed: it is not called",
        "the telemetry OldShapeTelemetry has no event_handled: it is not called",
        "the telemetry OldShapeTelemetry has no outbox_published: it is not called",
    ]
    assert all(r.exc_info is None for r in warnings), "a missing hook is not an error with a traceback"
