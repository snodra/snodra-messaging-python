"""Drive one saga class with events and time, in memory: no hub, no broker, no database.

The fixture runs the library's own :class:`~snodra._saga_runtime.SagaRuntime` over the in-memory message store, so
handler discovery, associations, start keys, exactly-once markers, version checks, deadlines and dispatch records are
the ones a service runs. Nothing is retried: a handler that would be parked fails the step with its error. Every step
returns the fixture, so a test reads as one chain::

    fixture = SagaFixture(PaymentSaga).given_current_time(datetime(2026, 11, 3, 10, tzinfo=UTC))
    await fixture.when_event(OrderPlaced("o-1"))
    fixture.expect_active_sagas(1)
    fixture.expect_association("paymentRef", "pay-o-1")
    fixture.expect_dispatched_commands(RequestCharge("pay-o-1"))
    fixture.expect_scheduled_deadline("charge-timeout", datetime(2026, 11, 3, 10, 15, tzinfo=UTC))

What the dispatch expectations see is what the sagas sent in every ``when…`` step since the last ``given…`` step, in
order. Expectations read the state after any step, given ones included. A failed expectation raises
:class:`AssertionError` naming the saga and what it expected and found; a step whose handler would be parked raises
:class:`~snodra.SagaError` with the handler's error.

Time is the fixture's own clock (:attr:`DEFAULT_TIME` until :meth:`given_current_time`). :meth:`when_time_elapses`
advances it and fires every deadline that falls due, each at its own due time and in due order, so a deadline that
reschedules itself fires once per interval.
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import ClassVar, NoReturn, Self

from snodra._codec import JsonCodec
from snodra._eventstore import EventHeaders
from snodra._ids import new_id
from snodra._messages import type_name, type_version
from snodra._saga import SagaCommandFailed, SagaError, SagaModel
from snodra._saga_runtime import SagaRuntime
from snodra._store import Association, DeadlineDocument, DeadlineStatus, DispatchKind, FailureReason
from snodra._store_memory import MemoryStore
from snodra._timings import DEFAULT_TIMINGS
from snodra._versions import header_version, malformed

_MAX_DEADLINES_PER_STEP = 10_000
"""A step fires at most this many deadlines; more means one keeps rescheduling itself."""


class SagaFixture[S]:
    """One saga class, driven in memory."""

    DEFAULT_TIME: ClassVar[datetime] = datetime(2026, 1, 1, tzinfo=UTC)
    """The clock before :meth:`given_current_time`."""

    def __init__(self, saga: type[S], *, name: str | None = None) -> None:
        self._codec = JsonCodec()
        self._clock_ms = _ms(self.DEFAULT_TIME)
        self._store = MemoryStore()
        model = SagaModel(self._codec)
        model.add(saga, name)
        definition = model.definitions()[0]
        self._saga_name = definition.name
        self._runtime = SagaRuntime(
            model,
            self._store,
            self._codec,
            clock=lambda: self._clock_ms,
            timings=replace(DEFAULT_TIMINGS, saga_stage_max_attempts=1),
        )
        self._observed_from = 0

    # ---- given -------------------------------------------------------------------------------------------------

    async def given_events(self, *events: object) -> Self:
        """Delivers the events without observing what they cause: the expectations start after them."""
        for event in events:
            await self._deliver(event)
        self._observed_from = len(self._store._testing_dispatch())
        return self

    def given_current_time(self, now: datetime) -> Self:
        """Sets the fixture's clock to ``now``; deadlines are scheduled against it."""
        self._clock_ms = _ms(now)
        self._observed_from = len(self._store._testing_dispatch())
        return self

    # ---- when --------------------------------------------------------------------------------------------------

    async def when_event(self, event: object, *, headers: Mapping[str, str] | None = None) -> Self:
        """Delivers ``event``, with ``headers`` that a header association and the handler read."""
        await self._deliver(event, headers)
        return self

    async def when_command_failed(self, command: object, reason: FailureReason, message: str = "") -> Self:
        """Tells the saga that ``command``, which it sent, failed with ``reason``, as the dispatch relay does: a
        ``SagaCommandFailed`` for the instance that sent it, with its idempotency key and that command's correlation
        id. ``command`` is matched by type and JSON payload against everything the sagas recorded (the last such entry
        when several are equal)."""
        type_ = type_name(command)
        payload = _json(self._codec.encode(command))
        sent = [
            entry
            for entry in self._store._testing_dispatch()
            if entry.kind is DispatchKind.COMMAND and entry.type_name == type_ and _json(entry.payload) == payload
        ]
        if not sent:
            found = [
                (entry.type_name, _json(entry.payload))
                for entry in self._store._testing_dispatch()
                if entry.kind is DispatchKind.COMMAND
            ]
            raise SagaError(
                f"{self._saga_name}: no saga sent {type_} {payload}, so it cannot have failed; "
                f"the commands sent are {_show(found)}"
            )
        entry = sent[-1]
        # What the relay's notice carries (snodra/_saga_dispatch.py, _deliver_notice): the failed command's
        # correlation id, never the notice's own id.
        notice_headers = {"correlation-id": entry.headers.get("correlation-id", entry.id)}
        notice = SagaCommandFailed(
            saga_id=entry.saga_id,
            command_type=entry.type_name,
            idempotency_key=entry.id,
            reason=reason.value,
            message=message,
        )
        await self._runtime.process_notice(notice, notice_headers)
        await self._fail_if_parked()
        return self

    async def when_time_elapses(self, duration: timedelta) -> Self:
        """Advances the clock by ``duration``, firing the deadlines that fall due on the way, each at its due time."""
        if duration.total_seconds() < 0:
            raise ValueError(f"Time cannot elapse backwards: {duration}")
        target = self._clock_ms + int(duration.total_seconds() * 1000)
        fired = 0
        while True:
            due = [
                deadline
                for deadline in self._store._testing_deadlines()
                if deadline.status == DeadlineStatus.SCHEDULED and deadline.due_at_ms <= target
            ]
            if not due:
                break
            fired += 1
            if fired > _MAX_DEADLINES_PER_STEP:
                raise AssertionError(
                    f"{self._saga_name}: More than {_MAX_DEADLINES_PER_STEP} deadlines fell due in one step: "
                    f"a deadline of {self._saga_name} keeps rescheduling itself"
                )
            next_deadline = min(due, key=lambda deadline: deadline.due_at_ms)
            if next_deadline.due_at_ms > self._clock_ms:
                self._clock_ms = next_deadline.due_at_ms
            await self._runtime.apply_deadline(next_deadline)
        self._clock_ms = target
        return self

    # ---- expect ------------------------------------------------------------------------------------------------

    def expect_active_sagas(self, count: int) -> Self:
        """The number of live (not ended) saga instances."""
        live = sum(1 for saga in self._store._testing_sagas() if not saga.ended)
        if live != count:
            self._fail(f"expected {count} active sagas but found {live}")
        return self

    def expect_association(self, key: str, value: str) -> Self:
        """Some live instance is associated with ``key = value``."""
        live = [saga for saga in self._store._testing_sagas() if not saga.ended]
        if not any(Association(key, value) in saga.associations for saga in live):
            found = [[f"{association.key}={association.value}" for association in saga.associations] for saga in live]
            self._fail(f"expected a live saga associated with {key}={value} but found {_show_associations(found)}")
        return self

    def expect_dispatched_commands(self, *commands: object) -> Self:
        """Exactly these commands were sent, in this order (by type and JSON payload); none without arguments."""
        return self._expect_dispatched(DispatchKind.COMMAND, "commands", commands)

    def expect_published_events(self, *events: object) -> Self:
        """Exactly these events were published, in this order (by type and JSON payload); none without arguments."""
        return self._expect_dispatched(DispatchKind.EVENT, "events", events)

    def expect_scheduled_deadline(self, name: str, at: datetime) -> Self:
        """A deadline ``name`` is scheduled to fire at exactly ``at``."""
        scheduled = self._scheduled()
        if not any(deadline.name == name and deadline.due_at_ms == _ms(at) for deadline in scheduled):
            self._fail(f"expected a deadline '{name}' at {at.isoformat()} but found {_describe_deadlines(scheduled)}")
        return self

    def expect_no_scheduled_deadlines(self) -> Self:
        """No deadline is scheduled any more (every one fired or was cancelled)."""
        scheduled = self._scheduled()
        if scheduled:
            self._fail(f"expected no scheduled deadlines but found {_describe_deadlines(scheduled)}")
        return self

    def expect_saga_ended(self) -> Self:
        """The saga ended: it started at least one instance and none is live."""
        sagas = self._store._testing_sagas()
        if not sagas:
            self._fail("expected the saga to have ended but no instance was ever started")
        live = sum(1 for saga in sagas if not saga.ended)
        if live:
            self._fail(f"expected the saga to have ended but {live} of {len(sagas)} instances are not ended")
        return self

    # ---- internals ---------------------------------------------------------------------------------------------

    async def _deliver(self, event: object, headers: Mapping[str, str] | None = None) -> None:
        all_headers = {
            EventHeaders.TYPE: type_name(event),
            EventHeaders.ID: new_id(),
            EventHeaders.SCHEMA_VERSION: str(type_version(event)),
            **(headers or {}),
        }
        type_, event_id = all_headers[EventHeaders.TYPE], all_headers[EventHeaders.ID]
        if not type_.strip() or not event_id.strip():
            raise ValueError("a fixture event needs a nonblank type and id")
        if not self._runtime.interested(type_):
            return
        version = header_version(all_headers)
        if version is None:
            raise ValueError(malformed(all_headers))
        if self._runtime.event_version(type_) != version:
            return
        all_headers.setdefault(EventHeaders.CORRELATION_ID, event_id)
        await self._runtime.process(type_, self._codec.encode(event), all_headers, event_id)
        await self._fail_if_parked()

    async def _fail_if_parked(self) -> None:
        failures = await self._store.sagas.failures.list()
        if not failures:
            return
        failure = failures[0]
        for parked in failures:
            await self._store.sagas.failures.delete(parked.id)
        raise SagaError(
            f"Saga {failure.saga_type} failed handling {failure.event_type}: {failure.error}. "
            "A step fails when a handler throws or when the saga state cannot be written to or read from JSON."
        )

    def _expect_dispatched(self, kind: DispatchKind, label: str, expected: tuple[object, ...]) -> Self:
        found = [
            (entry.type_name, _json(entry.payload))
            for entry in self._store._testing_dispatch()[self._observed_from :]
            if entry.kind is kind
        ]
        wanted = [(type_name(message), _json(self._codec.encode(message))) for message in expected]
        if found != wanted:
            if not wanted:
                self._fail(f"expected no {label} but found {_show(found)}")
            self._fail(f"expected {label} {_show(wanted)} but found {_show(found)}")
        return self

    def _scheduled(self) -> list[DeadlineDocument]:
        return [
            deadline for deadline in self._store._testing_deadlines() if deadline.status == DeadlineStatus.SCHEDULED
        ]

    def _fail(self, message: str) -> NoReturn:
        raise AssertionError(f"{self._saga_name}: {message}")


def _ms(value: datetime) -> int:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("a fixture time needs a time zone")
    return int(value.timestamp() * 1000)


def _json(payload: str | bytes) -> str:
    # Compare JSON types rather than Python values (True == 1); object key order is immaterial.
    return json.dumps(json.loads(payload), sort_keys=True)


def _show(messages: list[tuple[str, str]]) -> str:
    return "[" + ", ".join(f"{type_} {payload}" for type_, payload in messages) + "]"


def _show_associations(items: list[list[str]]) -> str:
    return "[" + ", ".join("[" + ", ".join(item) + "]" for item in items) + "]"


def _describe_deadlines(deadlines: list[DeadlineDocument]) -> str:
    if not deadlines:
        return "none"
    return "[" + ", ".join(f"'{deadline.name}' at {_iso(deadline.due_at_ms)}" for deadline in deadlines) + "]"


def _iso(epoch_ms: int) -> str:
    return datetime.fromtimestamp(epoch_ms / 1000, tz=UTC).isoformat()


__all__ = ["SagaFixture"]
