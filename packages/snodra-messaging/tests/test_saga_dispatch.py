"""The saga dispatch relay: order, outbox/command entries, retries, permanent failure and the notice."""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, replace
from typing import Any

import pytest
from snodra import (
    ErrorCode,
    HubError,
    JsonCodec,
    NeverSent,
    SagaCommandFailed,
    SagaContext,
    message_type,
    saga_start,
)
from snodra._saga import SagaModel
from snodra._saga_dispatch import SagaDispatchRelay
from snodra._saga_runtime import SagaRuntime
from snodra._store import DispatchFailure, DispatchKind, FailureReason, SagaDispatchDocument
from snodra._store_memory import MemoryStore
from snodra._timings import DEFAULT_TIMINGS
from snodra._versions import RequestVersions


@message_type("test.Start")
@dataclass(frozen=True)
class Start:
    order_id: str


class Sender:
    local = None
    has_configured_hubs = True

    def __init__(self, outcomes: list[BaseException | None] | None = None) -> None:
        self.outcomes = list(outcomes or [])
        self.calls: list[tuple[str, dict[str, str], str | None]] = []
        self.versions: list[RequestVersions | None] = []

    async def call_payload(
        self,
        type_: str,
        payload: bytes,
        kind: str = "command",
        *,
        routing_key: str | None = None,
        headers: dict[str, str] | None = None,
        retry: object = None,
        versions: RequestVersions | None = None,
    ) -> None:
        self.calls.append((type_, dict(headers or {}), routing_key))
        self.versions.append(versions)
        if self.outcomes:
            outcome = self.outcomes.pop(0)
            if outcome is not None:
                raise outcome

    def send_timeout_for(self, type_: str, send_timeout: float) -> float:
        return send_timeout


class RelaySaga:
    calls: int = 0

    @saga_start("order_id")
    async def started(self, event: Start, ctx: SagaContext) -> None:
        self.calls += 1


def _timings() -> Any:
    return replace(
        DEFAULT_TIMINGS,
        saga_dispatch_poll=0.001,
        saga_dispatch_initial_backoff=0.01,
        saga_dispatch_max_backoff=0.02,
        saga_dispatch_max_attempts=3,
        saga_dispatch_send_timeout=0.01,
        saga_notice_max_attempts=3,
    )


def _entry(
    saga_id: str,
    seq: int,
    kind: DispatchKind,
    *,
    type_name: str = "test.Charge",
    payload: str = '{"n":1}',
    versions: dict[str, str] | None = None,
) -> SagaDispatchDocument:
    return SagaDispatchDocument(
        id=f"{saga_id}:{seq}",
        saga_id=saga_id,
        seq=seq,
        kind=kind,
        type_name=type_name,
        payload=payload,
        headers={"correlation-id": "c-1"} | (versions or {}),
        routing_key="o-1" if kind is DispatchKind.COMMAND else None,
        created_at_ms=1_000,
    )


async def _relay(
    sender: Sender,
    clock: Any = None,
    notice: Any = None,
    *,
    store: MemoryStore | None = None,
    owner: str = "relay-a",
    **timings: Any,
) -> tuple[SagaDispatchRelay, MemoryStore]:
    if store is None:
        store = MemoryStore(clock=clock) if clock is not None else MemoryStore()
    relay = SagaDispatchRelay(
        store=store,
        sender=sender,  # type: ignore[arg-type]
        codec=__import__("snodra").JsonCodec(),
        notice=notice or (lambda notice, headers: asyncio.sleep(0, result=True)),
        clock=clock or (lambda: 1_000),
        timings=replace(_timings(), **timings),
        owner=owner,
    )
    return relay, store


async def test_commands_go_in_order_with_their_key_and_headers_and_the_event_goes_to_the_outbox() -> None:
    sender = Sender()
    relay, store = await _relay(sender)
    saga_id = "saga-1"
    command = _entry(saga_id, 0, DispatchKind.COMMAND)
    event = _entry(saga_id, 1, DispatchKind.EVENT, type_name="test.Done", payload='{"done":true}')
    async with store.transaction():
        await store.sagas.dispatch.record([event, command])
    await relay.run_once()
    assert [call[0] for call in sender.calls] == ["test.Charge"], "the event is not a command"
    _, headers, routing = sender.calls[0]
    assert headers["idempotency-key"] == command.id
    assert headers["saga-id"] == saga_id
    assert headers["correlationId"] == "c-1"
    assert routing == "o-1"
    assert await store.sagas.dispatch.next_pending(saga_id) is None
    outbox = await store.outbox.claim("relay-check", 60.0, 10)
    assert len(outbox) == 1
    assert outbox[0].id != event.id, "the outbox entry has an id of its own"
    assert outbox[0].type_name == "test.Done"
    assert outbox[0].key is None
    assert outbox[0].headers["correlationId"] == "c-1"


async def test_a_transient_failure_delays_the_saga_and_keeps_later_entries_waiting() -> None:
    clock = [1_000]
    sender = Sender([NeverSent("no hub")])
    relay, store = await _relay(sender, clock=lambda: clock[0])
    saga_id = "saga-2"
    command = _entry(saga_id, 0, DispatchKind.COMMAND)
    later = _entry(saga_id, 1, DispatchKind.COMMAND, type_name="test.Later")
    async with store.transaction():
        await store.sagas.dispatch.record([command, later])
    await relay.run_once()
    entry = await store.sagas.dispatch.next_pending(saga_id)
    assert entry is not None
    assert entry.attempts == 1
    assert entry.next_attempt_at_ms is not None
    assert entry.next_attempt_at_ms > clock[0]
    assert sender.calls == [("test.Charge", sender.calls[0][1], "o-1")]
    clock[0] = entry.next_attempt_at_ms
    await relay.run_once()
    assert [call[0] for call in sender.calls] == ["test.Charge", "test.Charge", "test.Later"]


async def test_a_permanent_failure_records_its_notice_and_the_later_entry_is_still_sent() -> None:
    sender = Sender([HubError(ErrorCode.PERMISSION_DENIED, "denied")])
    seen: list[SagaCommandFailed] = []

    async def notice(failure: SagaCommandFailed, headers: dict[str, str]) -> bool:
        seen.append(failure)
        return True

    relay, store = await _relay(sender, notice=notice)
    saga_id = "saga-3"
    command = _entry(saga_id, 0, DispatchKind.COMMAND)
    later = _entry(saga_id, 1, DispatchKind.COMMAND, type_name="test.Later")
    async with store.transaction():
        await store.sagas.dispatch.record([command, later])
    await relay.run_once()
    assert [call[0] for call in sender.calls] == ["test.Charge", "test.Later"]
    assert len(seen) == 1
    assert (seen[0].saga_id, seen[0].command_type, seen[0].idempotency_key, seen[0].reason) == (
        saga_id,
        "test.Charge",
        command.id,
        "DENIED",
    )
    entry = await store.sagas.dispatch.next_pending(saga_id)
    assert entry is None


async def test_a_stored_command_with_a_malformed_version_is_invalid_and_never_sent() -> None:
    seen: list[SagaCommandFailed] = []

    async def notice(failure: SagaCommandFailed, headers: dict[str, str]) -> bool:
        seen.append(failure)
        return True

    sender = Sender()
    relay, store = await _relay(sender, notice=notice)
    saga_id = "saga-bad-command"
    bad = _entry(
        saga_id,
        0,
        DispatchKind.COMMAND,
        versions={"snodra-schema-version": "3", "snodra-response-schema-version": "bad"},
    )
    later = _entry(saga_id, 1, DispatchKind.COMMAND, type_name="test.Later")
    async with store.transaction():
        await store.sagas.dispatch.record([bad, later])
    await relay.run_once()
    assert [call[0] for call in sender.calls] == ["test.Later"], "the invalid command is never sent, the next one is"
    assert [(f.command_type, f.reason) for f in seen] == [("test.Charge", "INVALID")]
    assert "snodra-response-schema-version" in seen[0].message
    failed = store._data.dispatch.rows[bad.id]
    assert failed.attempts == 0, "it was never attempted"
    assert await store.sagas.dispatch.next_pending(saga_id) is None


async def test_a_stored_event_with_a_malformed_version_is_invalid_and_never_published() -> None:
    sender = Sender()
    relay, store = await _relay(sender)
    saga_id = "saga-bad-event"
    bad = _entry(
        saga_id,
        0,
        DispatchKind.EVENT,
        type_name="test.Done",
        payload='{"done":true}',
        versions={"snodra-schema-version": "0"},
    )
    good = _entry(
        saga_id,
        1,
        DispatchKind.EVENT,
        type_name="test.Done",
        payload='{"done":true}',
        versions={"snodra-schema-version": "4"},
    )
    async with store.transaction():
        await store.sagas.dispatch.record([bad, good])
    await relay.run_once()
    outbox = await store.outbox.claim("relay-check", 60.0, 10)
    assert [e.headers["snodra-schema-version"] for e in outbox] == ["4"], "only the valid event is published"
    assert await store.sagas.dispatch.next_pending(saga_id) is None


async def test_a_stored_entry_without_versions_still_reads_1_and_a_lone_payload_version_reads_1_for_the_response() -> (
    None
):
    sender = Sender()
    relay, store = await _relay(sender)
    saga_id = "saga-old"
    old = _entry(saga_id, 0, DispatchKind.COMMAND)
    half = _entry(saga_id, 1, DispatchKind.COMMAND, type_name="test.Half", versions={"snodra-schema-version": "3"})
    async with store.transaction():
        await store.sagas.dispatch.record([old, half])
    await relay.run_once()
    assert [call[0] for call in sender.calls] == ["test.Charge", "test.Half"]
    assert [(v.payload, v.response) for v in sender.versions if v is not None] == [(1, 1), (3, 1)]


async def test_a_retryable_handler_error_is_transient_and_an_unknown_outcome_is_permanent() -> None:
    retryable = HubError(ErrorCode.HANDLER_ERROR, "later", b'{"snodra":"retryable"}')
    sender = Sender([retryable])
    relay, store = await _relay(sender)
    saga_id = "saga-4"
    entry = _entry(saga_id, 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    await relay.run_once()
    pending = await store.sagas.dispatch.next_pending(saga_id)
    assert pending is not None
    assert pending.attempts == 1

    unknown = HubError(ErrorCode.HANDLER_ERROR, "unknown", b'{"snodra":"unknown-outcome"}')
    sender2 = Sender([unknown])
    relay2, store2 = await _relay(sender2)
    entry2 = _entry(saga_id, 0, DispatchKind.COMMAND)
    async with store2.transaction():
        await store2.sagas.dispatch.record([entry2])
    await relay2.run_once()
    assert await store2.sagas.dispatch.next_pending(saga_id) is None


async def test_a_deadline_fires_once_after_it_is_due_and_a_cancelled_one_never_fires() -> None:
    from snodra._deadline import DeadlineScheduler
    from snodra._saga import saga_deadline
    from snodra._store import DeadlineDocument, DeadlineStatus

    class DeadlineSaga:
        fired: int = 0

        @saga_start("order_id")
        async def started(self, event: Start, ctx: SagaContext) -> None:
            ctx.deadlines.schedule(60, "timeout", {"why": "late"})

        @saga_deadline("timeout", end=True)
        async def timeout(self, payload: dict[str, str], ctx: SagaContext) -> None:
            self.fired += 1

    clock = [1_000]
    store = MemoryStore(clock=lambda: clock[0])
    model = SagaModel()
    model.add(DeadlineSaga)
    runtime = SagaRuntime(model, store, __import__("snodra").JsonCodec(), clock=lambda: clock[0], timings=_timings())
    await runtime.process("test.Start", b'{"orderId":"o-1"}', {"id": "e-1", "type": "test.Start"}, "e-1")
    definition = model.definitions()[0]
    saga = (await store.sagas.sagas.find_live(definition.name, "order_id", "o-1", tx=store.plain()))[0]
    scheduled = await store.sagas.deadlines.claim_due("early", 1_000, 2_000)
    assert scheduled is None, "not due yet"
    scheduler = DeadlineScheduler(
        deadlines=store.sagas.deadlines, sagas=runtime, clock=lambda: clock[0], timings=_timings()
    )
    clock[0] = 61_000
    assert await scheduler.run_once()
    stored = await store.sagas.sagas.find_by_id(saga.id, tx=store.plain())
    assert stored is not None
    assert stored.ended is True
    assert stored.version == 1
    assert await store.sagas.deadlines.claim_due("late", 61_000, 62_000) is None, "fired"

    # A cancelled deadline never fires, and an ended saga's deadline is cancelled.
    other = DeadlineDocument(
        id="dead-2",
        saga_type=definition.name,
        saga_id=saga.id,
        name="timeout",
        payload=None,
        payload_type=None,
        due_at_ms=62_000,
        status=DeadlineStatus.SCHEDULED,
        claimed_by=None,
        claimed_until_ms=None,
        finished_at_ms=None,
        correlation_id=None,
    )
    async with store.transaction():
        await store.sagas.deadlines.insert(other)
        await store.sagas.deadlines.cancel(saga.id, other.id, 61_000)
    clock[0] = 70_000
    assert await scheduler.run_once() is False


class StubbornSender(Sender):
    """A local send that ignores cancellation; the relay must abandon it as a transient failure."""

    def __init__(self) -> None:
        super().__init__()
        self.release = asyncio.Event()
        self.started = asyncio.Event()

    async def call_payload(
        self,
        type_: str,
        payload: bytes,
        kind: str = "command",
        *,
        routing_key: str | None = None,
        headers: dict[str, str] | None = None,
        retry: object = None,
        versions: RequestVersions | None = None,
    ) -> None:
        self.started.set()
        try:
            await self.release.wait()
        except asyncio.CancelledError:
            await self.release.wait()


async def test_a_send_that_ignores_cancellation_is_abandoned_transiently() -> None:
    sender = StubbornSender()
    relay, store = await _relay(sender)
    saga_id = "saga-stubborn"
    entry = _entry(saga_id, 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    await relay.run_once()
    pending = await store.sagas.dispatch.next_pending(saga_id)
    assert pending is not None
    assert pending.attempts == 1, "an abandoned send is a transient attempt, never permanent"
    sender.release.set()
    await asyncio.sleep(0)


class HublessSender(Sender):
    """No configured hubs and no local handler."""

    has_configured_hubs = False


async def test_a_hubless_command_with_no_local_handler_is_no_handler_at_once() -> None:
    sender = HublessSender()
    relay, store = await _relay(sender)
    entry = _entry("saga-hubless", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    await relay.run_once()
    assert await store.sagas.dispatch.next_pending("saga-hubless") is None
    failed = await store.sagas.dispatch.next_pending("saga-hubless")
    assert failed is None
    # The notice is pending; there is no second attempt and no retry time on the command.
    assert await store.sagas.dispatch.pending() == 0


async def test_transient_failures_end_as_exhausted_with_a_notice() -> None:
    clock = [1_000]
    sender = Sender([NeverSent("down"), NeverSent("down"), NeverSent("down")])

    async def notice(failure: SagaCommandFailed, headers: dict[str, str]) -> bool:
        return False

    relay, store = await _relay(sender, clock=lambda: clock[0], notice=notice)
    entry = _entry("saga-exhausted", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    for _ in range(3):
        await relay.run_once()
        pending = await store.sagas.dispatch.next_pending("saga-exhausted")
        if pending is None:
            break
        assert pending.next_attempt_at_ms is not None
        clock[0] = pending.next_attempt_at_ms
    assert await store.sagas.dispatch.next_pending("saga-exhausted") is None
    assert await store.sagas.dispatch.pending() == 0
    row = store._data.dispatch.rows[entry.id]
    assert row.failure_reason is FailureReason.EXHAUSTED
    assert row.notice_pending is True


async def test_a_notice_that_cannot_be_delivered_is_retried_then_cleared() -> None:
    clock = [1_000]
    sender = Sender([HubError(ErrorCode.PERMISSION_DENIED, "denied")])
    attempts: list[int] = []

    async def notice(failure: SagaCommandFailed, headers: dict[str, str]) -> bool:
        attempts.append(1)
        return len(attempts) >= 2

    relay, store = await _relay(sender, clock=lambda: clock[0], notice=notice)
    entry = _entry("saga-notice", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    await relay.run_once()
    assert len(attempts) == 1, "the first delivery failed and was retried"
    # Find the notice's next time and advance to it.
    row = next(iter(store._data.dispatch.rows.values()))
    assert row.notice_next_at_ms is not None
    clock[0] = row.notice_next_at_ms
    await relay.run_once()
    assert len(attempts) == 2
    cleared = next(iter(store._data.dispatch.rows.values()))
    assert not cleared.notice_pending


async def test_cancelling_the_relay_abandons_a_blocked_send_without_a_task_leak() -> None:
    sender = StubbornSender()
    relay, store = await _relay(sender)
    saga_id = "saga-cancel"
    entry = _entry(saga_id, 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    running = asyncio.create_task(relay.run_once())
    await asyncio.wait_for(sender.started.wait(), 2.0)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    relay.stop()
    sender.release.set()
    for _ in range(100):
        if not relay._tasks and not relay._abandoned:
            break
        await asyncio.sleep(0.01)
    assert not relay._tasks
    assert not relay._abandoned
    assert not [
        task for task in asyncio.all_tasks() if task.get_name() == "snodra:saga-dispatch:send" and not task.done()
    ]


def _retryable(text: str = "the partner is busy") -> HubError:
    return HubError(ErrorCode.HANDLER_ERROR, text, b'{"snodra":"retryable"}')


async def test_a_failed_send_is_logged_once_and_not_as_abandoned(caplog: pytest.LogCaptureFixture) -> None:
    sender = Sender([_retryable()])
    relay, store = await _relay(sender)
    entry = _entry("saga-logged", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    with caplog.at_level(logging.DEBUG, logger="snodra"):
        await relay.run_once()
    assert not [r for r in caplog.records if "abandoned" in r.getMessage()], "the send answered: nothing was abandoned"
    warnings = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert len(warnings) == 1, [r.getMessage() for r in warnings]
    text = warnings[0].getMessage()
    assert entry.id in text
    assert "test.Charge" in text
    assert "attempt 1 of 3" in text
    pending = await store.sagas.dispatch.next_pending("saga-logged")
    assert pending is not None
    assert pending.next_attempt_at_ms is not None
    assert "next at" in text


async def test_a_send_cut_at_the_timeout_is_logged_as_abandoned(caplog: pytest.LogCaptureFixture) -> None:
    sender = StubbornSender()
    relay, store = await _relay(sender)
    entry = _entry("saga-cut", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    with caplog.at_level(logging.WARNING, logger="snodra"):
        await relay.run_once()
    (record,) = [r for r in caplog.records if r.levelno >= logging.WARNING]
    assert "abandoned" in record.getMessage()
    assert entry.id in record.getMessage()
    sender.release.set()
    for _ in range(100):
        if not relay._abandoned:
            break
        await asyncio.sleep(0.01)
    assert not relay._abandoned


class _SlowSender(Sender):
    """A send that takes ``seconds``, or that lasts until its ``release`` is set."""

    def __init__(self, seconds: float = 0.0, bound: float | None = None, *, release: bool = False) -> None:
        super().__init__()
        self.seconds = seconds
        self.bound = bound
        self.release: asyncio.Event | None = asyncio.Event() if release else None
        self.started = asyncio.Event()

    async def call_payload(self, type_: str, payload: bytes, kind: str = "command", **kwargs: Any) -> None:
        self.calls.append((type_, dict(kwargs.get("headers") or {}), kwargs.get("routing_key")))
        self.started.set()
        if self.release is None:
            await asyncio.sleep(self.seconds)
        else:
            await self.release.wait()

    def send_timeout_for(self, type_: str, send_timeout: float) -> float:
        return send_timeout if self.bound is None else self.bound


def _counting_renewals(store: MemoryStore, log: list[str], refuse_after: int | None = None) -> None:
    dispatch = store.sagas.dispatch
    original = dispatch.renew_lease
    made = [0]

    async def renew_lease(saga_id: str, owner: str, until_ms: int) -> bool:
        made[0] += 1
        log.append("renew")
        if refuse_after is not None and made[0] > refuse_after:
            return False
        return await original(saga_id, owner, until_ms)

    dispatch.renew_lease = renew_lease  # type: ignore[method-assign]


async def test_the_lease_is_renewed_while_a_send_runs() -> None:
    from snodra._store import now_ms

    store = MemoryStore()
    renewals: list[str] = []
    _counting_renewals(store, renewals)
    slow = _SlowSender(release=True)
    # The lease holds a third longer than the renewal period the send waits through: a claiming relay run right after
    # the third renewal finds the lease held, with no sleep of the test's own deciding it.
    relay, _ = await _relay(slow, clock=now_ms, store=store, saga_dispatch_lease=0.3, saga_dispatch_send_timeout=5.0)
    other_sender = Sender()
    other, _ = await _relay(other_sender, clock=now_ms, store=store, owner="relay-b", saga_dispatch_lease=0.3)
    entry = _entry("saga-long", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    running = asyncio.create_task(relay.run_once())
    await asyncio.wait_for(slow.started.wait(), 2.0)
    for _ in range(300):
        if len(renewals) >= 3:
            break
        await asyncio.sleep(0.01)
    assert len(renewals) >= 3, f"the lease of a send longer than it was renewed: {renewals}"
    await other.run_once()
    assert other_sender.calls == [], "the second relay never took the saga over while the send ran"
    assert not running.done(), "the send is still running with its lease renewed"
    assert slow.release is not None
    slow.release.set()
    await asyncio.wait_for(running, 2.0)
    assert await store.sagas.dispatch.next_pending("saga-long") is None


async def test_the_lease_is_renewed_before_each_entry() -> None:
    store = MemoryStore()
    events: list[str] = []
    _counting_renewals(store, events)

    class Recording(Sender):
        async def call_payload(self, type_: str, payload: bytes, kind: str = "command", **kwargs: Any) -> None:
            events.append(f"send:{kwargs['headers']['idempotency-key']}")

    relay, _ = await _relay(Recording(), store=store)
    entries = [_entry("saga-each", seq, DispatchKind.COMMAND) for seq in range(3)]
    async with store.transaction():
        await store.sagas.dispatch.record(entries)
    await relay.run_once()
    assert events == ["renew", "send:saga-each:0", "renew", "send:saga-each:1", "renew", "send:saga-each:2"]

    # A lease lost before an entry ends the saga's turn: that entry is not sent.
    lost = MemoryStore()
    seen: list[str] = []
    _counting_renewals(lost, seen, refuse_after=1)
    sender = Sender()
    relay, _ = await _relay(sender, store=lost)
    async with lost.transaction():
        await lost.sagas.dispatch.record([_entry("saga-lost", seq, DispatchKind.COMMAND) for seq in range(2)])
    await relay.run_once()
    assert [call[1]["idempotency-key"] for call in sender.calls] == ["saga-lost:0"]
    pending = await lost.sagas.dispatch.next_pending("saga-lost")
    assert pending is not None
    assert (pending.seq, pending.attempts) == (1, 0), "left untouched for the lease's holder"


async def test_a_notice_nobody_handles_is_logged_and_cleared(caplog: pytest.LogCaptureFixture) -> None:
    from snodra._events import EventRegistry
    from snodra._local_dispatch import LocalEventDispatcher
    from snodra._saga_failure import NoticeDispatcher

    store = MemoryStore()
    local = LocalEventDispatcher(
        store=store, registry=EventRegistry(), codec=JsonCodec(), sagas=None, clock=lambda: 1_000
    )
    dispatcher = NoticeDispatcher(local=local, codec=JsonCodec())
    calls: list[str] = []

    async def notice(failure: SagaCommandFailed, headers: Any) -> bool:
        calls.append(failure.idempotency_key)
        return await dispatcher.dispatch(failure, headers)

    relay, _ = await _relay(Sender([HubError(ErrorCode.PERMISSION_DENIED, "denied")]), store=store, notice=notice)
    entry = _entry("saga-alone", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    with caplog.at_level(logging.ERROR, logger="snodra"):
        await relay.run_once()
        await relay.run_once()
    assert calls == [entry.id], "one attempt, no retry"
    row = store._data.dispatch.rows[entry.id]
    assert not row.notice_pending, "cleared"
    assert [r for r in caplog.records if "nothing in this service handles SagaCommandFailed" in r.getMessage()]


async def test_a_store_failure_on_an_event_entry_leaves_it_untouched(caplog: pytest.LogCaptureFixture) -> None:
    sender = Sender()
    relay, store = await _relay(sender)
    entry = _entry("saga-store", 0, DispatchKind.EVENT, type_name="test.Done", payload='{"done":true}')
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    append = store.outbox.append
    down = [True]

    async def failing_append(outbox_entry: Any, *, tx: Any = None) -> None:
        if down[0]:
            raise RuntimeError("the database is down")
        await append(outbox_entry, tx=tx)

    store.outbox.append = failing_append  # type: ignore[method-assign,assignment]
    notices: list[SagaCommandFailed] = []

    async def notice(failure: SagaCommandFailed, headers: Any) -> bool:
        notices.append(failure)
        return True

    relay._notice = notice
    with caplog.at_level(logging.WARNING, logger="snodra"):
        for _ in range(5):  # more passes than the attempts: an event entry is never given up
            await relay.run_once()
    pending = await store.sagas.dispatch.next_pending("saga-store")
    assert pending is not None
    assert (pending.attempts, pending.next_attempt_at_ms, pending.failed_at_ms) == (0, None, None), "untouched"
    assert notices == [], "a notice is about commands"
    assert [r for r in caplog.records if "saga-store" in r.getMessage()]
    down[0] = False
    await relay.run_once()
    assert await store.sagas.dispatch.next_pending("saga-store") is None, "sent at the next poll"
    assert len(await store.outbox.claim("check", 60.0, 10)) == 1


async def test_a_permanent_failure_keeps_the_attempts_made() -> None:
    clock = [1_000]
    sender = Sender([NeverSent("down"), HubError(ErrorCode.PERMISSION_DENIED, "denied")])
    relay, store = await _relay(sender, clock=lambda: clock[0])
    entry = _entry("saga-kept", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([entry])
    await relay.run_once()
    pending = await store.sagas.dispatch.next_pending("saga-kept")
    assert pending is not None
    assert pending.attempts == 1
    assert pending.next_attempt_at_ms is not None
    clock[0] = pending.next_attempt_at_ms
    await relay.run_once()
    row = store._data.dispatch.rows[entry.id]
    assert row.failure_reason is FailureReason.DENIED
    assert row.attempts == 1, "a permanent failure records the attempts made before it, as they were"


async def test_the_send_bound_follows_the_hubs_bound(hub: Any) -> None:
    from fakehub import ack
    from helpers import eventually, start_app

    # The relay waits as long as the sender says the call may take, not only its own send timeout.
    slow = _SlowSender(0.1, bound=1.0)
    relay, store = await _relay(slow, saga_dispatch_send_timeout=0.02)
    async with store.transaction():
        await store.sagas.dispatch.record([_entry("saga-bound", 0, DispatchKind.COMMAND)])
    await relay.run_once()
    assert await store.sagas.dispatch.next_pending("saga-bound") is None, "not cut at the relay's own bound"

    # Through the hub the bound is the hub's bound for the type, plus the wait for a hub and the guards.
    app = await start_app(hub)
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1", max_ms=60_000, type_timeouts_ms={"test.Charge": 90_000}))
    await eventually(lambda: app._pool.first_ack() is not None)
    # The wait for a hub (5 s, no default timeout), the hub's bound for the type, the last hop's guard (1 s), 10 s.
    assert app._sender.send_timeout_for("test.Charge", 60.0) == 5.0 + 90.0 + 1.0 + 10.0
    assert app._sender.send_timeout_for("test.Other", 60.0) == 60.0 + 5.0 + 1.0 + 10.0
    assert app._sender.send_timeout_for("test.Other", 120.0) == 120.0, "never below the relay's own"


async def test_a_slow_notice_handler_does_not_hold_back_the_sagas_of_the_pass() -> None:
    store = MemoryStore()
    notice_started = asyncio.Event()
    release = asyncio.Event()

    async def notice(failure: SagaCommandFailed, headers: Any) -> bool:
        notice_started.set()
        await release.wait()
        return True

    sender = Sender()
    relay, _ = await _relay(sender, store=store, notice=notice)
    failed = _entry("saga-noticed", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([failed])
    await store.sagas.dispatch.mark_failed(
        failed.id,
        DispatchFailure(
            attempts=1, reason=FailureReason.DENIED, message="denied", failed_at_ms=1_000, notice_at_ms=1_000
        ),
    )
    due = _entry("saga-free", 0, DispatchKind.COMMAND)
    async with store.transaction():
        await store.sagas.dispatch.record([due])
    running = asyncio.create_task(relay.run_once())
    await asyncio.wait_for(notice_started.wait(), 2.0)
    for _ in range(200):
        if sender.calls:
            break
        await asyncio.sleep(0.01)
    assert [call[1]["idempotency-key"] for call in sender.calls] == ["saga-free:0"], (
        "the other saga was dispatched while the notice handler still ran"
    )
    assert not running.done()
    release.set()
    await asyncio.wait_for(running, 2.0)
