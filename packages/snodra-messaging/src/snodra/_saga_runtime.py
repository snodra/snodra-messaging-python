"""Stage 2 of local event dispatch: applying an event to every interested saga type.

For each (event, saga type) one transaction records the marker ``saga:<type>:<eventId>``, runs the handlers of the
matching instances, and writes the new state, the dispatch entries and the deadline changes together. An optimistic
version makes one instance apply one event at a time; a conflict retries the event, and an event whose handler keeps
failing is parked in ``saga_failures`` with its marker. The consumer acknowledges the record only after this stage.

A parked event is re-applied from :class:`snodra.SagaFailures` (:meth:`SagaRuntime.reapply`): the same attempts, with
the failure's deletion in place of the marker in the applying transaction, so it is applied once.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-4-sagas.
"""

from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Awaitable, Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Final

from snodra._backoff import jitter
from snodra._codec import Codec
from snodra._deadletters import STORE_BOUND
from snodra._errors import NotRunHere
from snodra._events import EventHeaders
from snodra._messages import type_name
from snodra._saga import (
    COMMAND_FAILED_TYPE,
    SagaCommandFailed,
    SagaContext,
    SagaDefinition,
    SagaError,
    SagaEventBinding,
    SagaModel,
    saga_handling,
    start_key,
)
from snodra._store import (
    Association,
    Conflict,
    DeadlineDocument,
    MessageStore,
    SagaDocument,
    SagaFailureDocument,
    now_ms,
)
from snodra._telemetry import NoTelemetry, Telemetry
from snodra._timings import Timings

log = logging.getLogger(__name__)

MAX_ERROR_CHARS: Final = 2000
"""A parked failure's error text is cut to this many characters."""


class _VersionConflict(Exception):
    """The stored version or start key changed after this attempt read it: the attempt is retried."""


class _GaveUp(Exception):
    """Every attempt failed; the event is parked."""

    def __init__(self, last: BaseException, attempts: int) -> None:
        super().__init__(str(last))
        self.last = last
        self.attempts = attempts


@dataclass(frozen=True, slots=True)
class _Applied:
    """What one attempt of an event did for one saga type, once its transaction committed."""

    kind: str
    """``handled``, ``no_match``, ``duplicate``, or ``gone`` (a re-apply whose parked event was retried or discarded
    meanwhile)."""
    started: int = 0
    ended: int = 0


@dataclass(frozen=True, slots=True)
class _Fired:
    """What firing a claimed deadline did, once its transaction committed."""

    fired: bool
    ended: bool = False


@dataclass(frozen=True, slots=True)
class _Planned:
    """One instance's new document and the effects to write with it."""

    document: SagaDocument
    expected_version: int | None
    entries: tuple[object, ...]
    deadline_ops: tuple[tuple[str, object], ...]
    created: bool


class SagaRuntime:
    """The saga stage of one app: its definitions, transactions and retries."""

    def __init__(
        self,
        model: SagaModel,
        store: MessageStore,
        codec: Codec,
        *,
        clock: Callable[[], int] = now_ms,
        timings: Timings,
        command_response: Callable[[str], int | None] = lambda _: None,
        telemetry: Telemetry | None = None,
    ) -> None:
        self._command_response = command_response
        self._telemetry: Telemetry = NoTelemetry() if telemetry is None else telemetry
        self._model = model
        self._store = store
        self._codec = codec
        self._clock = clock
        self._timings = timings
        self._running = False

    @property
    def event_types(self) -> set[str]:
        """The event types some saga reacts to."""
        return self._model.event_types()

    def interested(self, event_type: str) -> bool:
        return self._model.interested(event_type)

    def event_version(self, event_type: str) -> int | None:
        """The version of the event type that the sagas consume; None when none reacts to it."""
        return self._model.event_version(event_type)

    def definition(self, name: str) -> SagaDefinition | None:
        return self._model.definition(name)

    async def process(
        self,
        event_type: str,
        payload: bytes,
        headers: Mapping[str, str],
        event_id: str,
    ) -> bool:
        """Applies one event to every interested saga type; whether it reached at least one instance."""
        applied = False
        for definition in self._model.for_event(event_type):
            kind = await self._deliver(definition, event_type, payload, headers, event_id)
            if kind != "no_match":
                applied = True
        return applied

    async def process_notice(
        self,
        notice: SagaCommandFailed,
        headers: Mapping[str, str] | None = None,
    ) -> bool:
        """Applies a local ``SagaCommandFailed`` to its instance by id; whether a handler took it."""
        payload = self._codec.encode(notice)
        merged = dict(headers or {})
        merged.setdefault(EventHeaders.ID, notice.notice_id)
        merged.setdefault(EventHeaders.CORRELATION_ID, merged.get("correlation-id", notice.notice_id))
        return await self.process(COMMAND_FAILED_TYPE, payload, merged, notice.notice_id)

    async def apply_deadline(self, deadline: DeadlineDocument) -> bool:
        """Fires one claimed deadline; a conflict retries, a handler failure is left for the next claim."""
        definition = self._model.definition(deadline.saga_type)
        if definition is None:
            raise SagaError(
                f"deadline {deadline.id} belongs to saga type {deadline.saga_type!r}, which this service does not have"
            )
        try:
            fired = await self._with_retries(
                f"deadline {deadline.id} of saga {deadline.saga_id}",
                lambda: self._fire(definition, deadline),
                park=False,
            )
        except _GaveUp as error:
            raise error.last from error
        # Counted after the commit: an attempt that is retried counts nothing.
        if fired.fired:
            self._telemetry.deadline_fired(deadline.name)
        if fired.ended:
            self._telemetry.saga_ended(definition.name)
        return fired.fired

    def runs(self, saga_type: str) -> bool:
        """Whether this service runs the saga type ``saga_type``."""
        return self._model.definition(saga_type) is not None

    async def reapply(self, failure: SagaFailureDocument) -> bool:
        """Re-delivers a parked event to its saga type, ignoring its marker (parking left it): in one transaction the
        failure is deleted and the event applied, with the attempts of a delivery and through the same handler
        selection. True when it was applied, or matched no instance (the failure is deleted); false when it failed
        again (the failure stays, with the attempts of this try added and the new error, and is not counted as parked a
        second time) or was no longer parked. Counted as a delivery is.

        Raises :class:`~snodra.NotRunHere` when the saga type does not run in this service, leaving the failure as it
        was."""
        definition = self._model.definition(failure.saga_type)
        if definition is None:
            raise NotRunHere(
                f"saga type {failure.saga_type} does not run on this instance: parked event {failure.id} is left as it "
                "was"
            )
        kind = await self._deliver(
            definition,
            failure.event_type,
            failure.payload.encode("utf-8"),
            failure.headers,
            failure.event_id,
            retry_of=failure,
        )
        return kind in ("handled", "no_match")

    # ---- delivery -------------------------------------------------------------------------------

    async def _deliver(
        self,
        definition: SagaDefinition,
        event_type: str,
        payload: bytes,
        headers: Mapping[str, str],
        event_id: str,
        *,
        retry_of: SagaFailureDocument | None = None,
    ) -> str:
        telemetry = self._telemetry
        try:
            applied = await self._with_retries(
                f"saga type {definition.name} event {event_id}",
                lambda: self._attempt(definition, event_type, payload, headers, event_id, retry_of),
                park=True,
                on_conflict=lambda: telemetry.saga_event(definition.name, "conflict"),
            )
        except _GaveUp as failure:
            if retry_of is not None:
                await self._park_again(retry_of, failure)
            elif await self._park(definition, event_type, payload, headers, event_id, failure):
                telemetry.saga_event(definition.name, "parked")
            return "parked"
        # Counted after the commit; a duplicate counts nothing.
        if applied.kind == "handled":
            for _ in range(applied.started):
                telemetry.saga_started(definition.name)
            for _ in range(applied.ended):
                telemetry.saga_ended(definition.name)
            telemetry.saga_event(definition.name, "handled")
        elif applied.kind == "no_match":
            telemetry.saga_event(definition.name, "no_match")
        return applied.kind

    async def _with_retries[T](
        self,
        what: str,
        attempt: Callable[[], Awaitable[T]],
        *,
        park: bool,
        on_conflict: Callable[[], None] | None = None,
    ) -> T:
        """Runs ``attempt`` until it returns, within the stage's attempts in all (``saga_stage_max_attempts``): every
        attempt, a conflict and any other failure alike, uses one of them. A conflict backs off with the stage's
        jittered exponential wait; any other failure is tried twice at most, whatever the limit.
        ``on_conflict`` is called for every conflict, the last one included."""
        conflicts = 0
        failures = 0
        max_attempts = self._timings.saga_stage_max_attempts
        while True:
            try:
                return await attempt()
            except asyncio.CancelledError:
                raise
            except (Conflict, _VersionConflict) as error:
                if on_conflict is not None:
                    on_conflict()
                conflicts += 1
                if conflicts + failures >= max_attempts:  # the attempts in all, a failed one included
                    raise _GaveUp(error, conflicts + failures) from error
                log.debug("%s conflicted on attempt %d: %s", what, conflicts + failures, error)
                await asyncio.sleep(self._stage_wait(conflicts + 1))
            except Exception as error:
                failures += 1
                # The attempts in all, a failed one included: a failure consumes one like a conflict, and a handler
                # that keeps failing is tried twice at most whatever the stage's limit.
                if failures >= min(2, max_attempts) or conflicts + failures >= max_attempts:
                    raise _GaveUp(error, conflicts + failures) from error
                log.debug("%s failed on attempt %d: %s", what, conflicts + failures, error)
                await asyncio.sleep(min(self._timings.saga_stage_initial_backoff, 0.05))

    def _stage_wait(self, attempt: int) -> float:
        base = min(
            self._timings.saga_stage_initial_backoff * 2 ** max(0, attempt - 2),
            self._timings.saga_stage_max_backoff,
        )
        return jitter(base, self._timings.saga_stage_max_backoff, random.random())

    async def _attempt(
        self,
        definition: SagaDefinition,
        event_type: str,
        payload: bytes,
        headers: Mapping[str, str],
        event_id: str,
        retry_of: SagaFailureDocument | None = None,
    ) -> _Applied:
        now = self._clock()
        marker_id = f"saga:{definition.name}:{event_id}"
        async with self._store.transaction():
            if retry_of is not None:
                # A re-apply: the marker exists by design; deleting the failure keeps two retries from both applying.
                if not await self._store.sagas.failures.delete(retry_of.id):
                    return _Applied("gone")
            else:
                if await self._store.sagas.markers.exists(marker_id):
                    return _Applied("duplicate")
                await self._store.sagas.markers.insert(marker_id, event_type, now)
            handlers = [binding for binding in definition.events if binding.event_type == event_type]
            if not handlers:
                if retry_of is not None:
                    raise SagaError(f"saga type {definition.name} no longer handles event type {event_type}")
                return _Applied("no_match")
            event = self._decode_event(handlers[0], payload)
            values = {binding: binding.association_value(event, headers) for binding in handlers}
            matched: dict[str, SagaDocument] = {}
            handled: dict[str, set[SagaEventBinding]] = {}
            for binding, value in values.items():
                if binding.by_id:
                    saga_id = getattr(event, "saga_id", None)
                    if saga_id is None:
                        continue
                    document = await self._store.sagas.sagas.find_by_id(saga_id)
                    if document is not None and document.type_name == definition.name and not document.ended:
                        matched.setdefault(document.id, document)
                        handled.setdefault(document.id, set()).update(handlers)
                    continue
                if value is None or binding.key is None:
                    continue
                for document in await self._store.sagas.sagas.find_live(definition.name, binding.key, value):
                    matched.setdefault(document.id, document)
                    handled.setdefault(document.id, set()).add(binding)
            planned: list[_Planned] = []
            # Oldest first across every association: the instances of one handler come back oldest first, and the
            # union of several handlers is in handler order otherwise.
            for document in sorted(matched.values(), key=lambda saga: (saga.created_at_ms, saga.id)):
                planned.append(
                    await self._invoke(
                        definition,
                        document.id,
                        event,
                        values,
                        headers,
                        event_id,
                        now,
                        document=document,
                        handlers=[binding for binding in handlers if binding in handled[document.id]],
                        associations=document.associations,
                        start_key_value=document.start_key,
                    )
                )
            for binding, value in values.items():
                if not binding.start or not binding.force_new or value is None or binding.key is None:
                    continue
                planned.append(
                    await self._invoke(
                        definition,
                        _new_id(),
                        event,
                        values,
                        headers,
                        event_id,
                        now,
                        document=None,
                        handlers=[h for h in handlers if h.key == binding.key and values.get(h) == value],
                        associations=(Association(binding.key, value),),
                        start_key_value=None,
                    )
                )
            if not matched:
                start = next(
                    (
                        binding
                        for binding, value in values.items()
                        if binding.start and not binding.force_new and value is not None
                    ),
                    None,
                )
                if start is not None and start.key is not None:
                    value = values[start]
                    assert value is not None
                    planned.append(
                        await self._invoke(
                            definition,
                            _new_id(),
                            event,
                            values,
                            headers,
                            event_id,
                            now,
                            document=None,
                            handlers=[h for h in handlers if h.key == start.key and values.get(h) == value],
                            associations=(Association(start.key, value),),
                            start_key_value=start_key(definition.name, start.key, value),
                        )
                    )
            if not planned:
                return _Applied("no_match")
            for item in planned:
                await self._write(item, now)
            return _Applied(
                "handled",
                started=sum(1 for item in planned if item.created),
                ended=sum(1 for item in planned if item.document.ended),
            )

    def _decode_event(self, binding: SagaEventBinding, payload: bytes) -> object:
        try:
            return self._codec.decode(payload, binding.message)
        except Exception as error:
            raise SagaError(f"saga handler {binding.label}: cannot read the event: {error}") from error

    async def _invoke(
        self,
        definition: SagaDefinition,
        saga_id: str,
        event: object,
        values: Mapping[SagaEventBinding, str | None],
        headers: Mapping[str, str],
        event_id: str,
        now: int,
        *,
        document: SagaDocument | None,
        handlers: Sequence[SagaEventBinding],
        associations: Sequence[Association],
        start_key_value: str | None,
    ) -> _Planned:
        instance = definition.cls() if document is None else self._model.decode_state(definition, document.state)
        version = 0 if document is None else document.version + 1
        correlation = headers.get(EventHeaders.CORRELATION_ID) or event_id
        traceparent = headers.get(EventHeaders.TRACEPARENT)
        context = SagaContext(
            saga_id=saga_id,
            version=version,
            now_ms=now,
            correlation_id=correlation,
            traceparent=traceparent,
            codec=self._codec,
            associations=associations,
            type_name_=definition.name,
            message_id=event_id,
            event_type=type_name(event),
            headers=headers,
            command_response=self._command_response,
        )
        for binding in handlers:
            with saga_handling():
                await _call_handler(binding.fn, instance, event, context)
            if binding.end:
                context.end()
            if context.ended:
                break
        state = self._model.encode_state(definition, instance)
        kept_start = start_key_value
        if kept_start is not None and not _keeps_start_key(definition, kept_start, context.associations):
            kept_start = None
        if context.ended:
            kept_start = None
        new_document = SagaDocument(
            id=saga_id,
            type_name=definition.name,
            state=state,
            associations=context.associations,
            start_key=kept_start,
            ended=context.ended,
            ended_at_ms=now if context.ended else None,
            version=version,
            created_at_ms=now if document is None else document.created_at_ms,
            updated_at_ms=now,
        )
        return _Planned(
            document=new_document,
            expected_version=None if document is None else document.version,
            entries=context.dispatch,
            deadline_ops=context.deadline_ops,
            created=document is None,
        )

    async def _write(self, planned: _Planned, now: int) -> None:
        document = planned.document
        if planned.expected_version is None:
            await self._store.sagas.sagas.insert(document)
        elif not await self._store.sagas.sagas.update(document, planned.expected_version):
            raise _VersionConflict(f"saga {document.id} is no longer at version {planned.expected_version}")
        for operation, value in planned.deadline_ops:
            if operation == "schedule":
                assert isinstance(value, DeadlineDocument)
                await self._store.sagas.deadlines.insert(value)
            elif operation == "cancel":
                await self._store.sagas.deadlines.cancel(document.id, str(value), now)
            else:
                await self._store.sagas.deadlines.cancel_by_name(document.id, str(value), now)
        if planned.entries:
            await self._store.sagas.dispatch.record(planned.entries)  # type: ignore[arg-type]
        if document.ended:
            await self._store.sagas.deadlines.cancel_all(document.id, now)

    async def _park(
        self,
        definition: SagaDefinition,
        event_type: str,
        payload: bytes,
        headers: Mapping[str, str],
        event_id: str,
        failure: _GaveUp,
    ) -> bool:
        """Parks the event with its marker; whether it was parked (not when the marker exists: another instance
        finished it)."""
        marker_id = f"saga:{definition.name}:{event_id}"
        now = self._clock()
        conservation = dict(headers)
        conservation.setdefault(EventHeaders.CORRELATION_ID, event_id)
        error = _describe(failure.last)
        try:
            async with self._store.transaction():
                if await self._store.sagas.markers.exists(marker_id):
                    return False
                await self._store.sagas.markers.insert(marker_id, event_type, now)
                await self._store.sagas.failures.save(
                    SagaFailureDocument(
                        id=f"{definition.name}:{event_id}",
                        saga_type=definition.name,
                        event_id=event_id,
                        event_type=event_type,
                        payload=payload.decode("utf-8", "replace"),
                        headers=conservation,
                        error=error,
                        attempts=failure.attempts,
                        first_failed_at_ms=now,
                        last_failed_at_ms=now,
                    )
                )
        except Conflict:
            return False
        log.error(
            "Saga type %s parked event %s of type %s after %d attempts: %s",
            definition.name,
            event_id,
            event_type,
            failure.attempts,
            error,
        )
        return True

    async def _park_again(self, failure: SagaFailureDocument, gave_up: _GaveUp) -> None:
        """A re-applied failure failed again: it stays, with the attempts of this try added and the new error."""
        error = _describe(gave_up.last)
        try:
            async with asyncio.timeout(STORE_BOUND), self._store.transaction():
                still_parked = await self._store.sagas.failures.failed_again(
                    failure.id, error, gave_up.attempts, self._clock()
                )
        except Conflict:
            # Another retry is applying (or discarding) it right now: that one decides what stays.
            log.warning(
                "Saga type %s failed again on parked event %s while another retry was applying it: %s",
                failure.saga_type,
                failure.event_id,
                error,
            )
            return
        except TimeoutError:
            # The bound ended the transaction: it rolled back, and the failure is left as it was.
            log.warning(
                "Saga type %s failed again on parked event %s and could not record it within %.0f s: %s",
                failure.saga_type,
                failure.event_id,
                STORE_BOUND,
                error,
            )
            return
        if still_parked:
            log.error("Saga type %s failed again on parked event %s: %s", failure.saga_type, failure.event_id, error)
        else:
            log.warning(
                "Saga type %s failed again on parked event %s, which was discarded or retried meanwhile: %s",
                failure.saga_type,
                failure.event_id,
                error,
            )

    # ---- deadlines ------------------------------------------------------------------------------

    async def _fire(self, definition: SagaDefinition, claimed: DeadlineDocument) -> _Fired:
        now = self._clock()
        async with self._store.transaction():
            if await self._store.sagas.deadlines.find_scheduled(claimed.id) is None:
                return _Fired(False)
            document = await self._store.sagas.sagas.find_by_id(claimed.saga_id)
            if document is None or document.ended:
                await self._store.sagas.deadlines.cancel(claimed.saga_id, claimed.id, now)
                return _Fired(False)
            handler = next((binding for binding in definition.deadlines if binding.name == claimed.name), None)
            if handler is None:
                log.error(
                    "Saga type %s has no deadline handler %r: cancelling %s",
                    definition.name,
                    claimed.name,
                    claimed.id,
                )
                await self._store.sagas.deadlines.cancel(claimed.saga_id, claimed.id, now)
                return _Fired(False)
            instance = self._model.decode_state(definition, document.state)
            correlation = claimed.correlation_id or claimed.id
            context = SagaContext(
                saga_id=document.id,
                version=document.version + 1,
                now_ms=now,
                correlation_id=correlation,
                traceparent=None,
                codec=self._codec,
                associations=document.associations,
                type_name_=definition.name,
                message_id=claimed.id,
                event_type=f"deadline:{claimed.name}",
                command_response=self._command_response,
            )
            payload: object | None = None
            if handler.payload_type is not None and claimed.payload is not None:
                payload = self._codec.decode(claimed.payload.encode(), handler.payload_type)
            with saga_handling():
                await _call_deadline(handler.fn, instance, payload, context, handler.payload_type)
            if handler.end:
                context.end()
            planned = await self._plan(definition, document, instance, context, now)
            if not await self._store.sagas.deadlines.mark_fired(claimed.id, now):
                raise _VersionConflict(f"deadline {claimed.id} changed while firing")
            await self._write(planned, now)
            return _Fired(True, ended=planned.document.ended)

    async def _plan(
        self,
        definition: SagaDefinition,
        document: SagaDocument,
        instance: object,
        context: SagaContext,
        now: int,
    ) -> _Planned:
        kept_start = document.start_key if not context.ended else None
        if kept_start is not None and not _keeps_start_key(definition, kept_start, context.associations):
            kept_start = None
        return _Planned(
            document=SagaDocument(
                id=document.id,
                type_name=definition.name,
                state=self._model.encode_state(definition, instance),
                associations=context.associations,
                start_key=kept_start,
                ended=context.ended,
                ended_at_ms=now if context.ended else None,
                version=document.version + 1,
                created_at_ms=document.created_at_ms,
                updated_at_ms=now,
            ),
            expected_version=document.version,
            entries=context.dispatch,
            deadline_ops=context.deadline_ops,
            created=False,
        )


@dataclass(frozen=True, slots=True)
class SagaCount:
    """The saga gauges as last counted in the message store."""

    active: Mapping[str, int]
    """The live (not ended) instances per saga type: every saga type of the app, and every type seen once, 0 when
    none."""
    pending: int
    """The dispatch entries neither dispatched nor given up."""


class SagaGaugeSampler:
    """Counts what the store knows and no hook reports: the live instances per saga type and the pending dispatch
    entries, at once and then every ``interval`` seconds. A failed count is logged and keeps the last values; the
    gauges read :attr:`count` from memory only."""

    def __init__(self, store: MessageStore, saga_types: Sequence[str], interval: float) -> None:
        self._store = store
        self._seen: tuple[str, ...] = tuple(saga_types)
        self._interval = interval
        self.count: SagaCount | None = None
        """None until the first full count."""

    async def sample_once(self) -> None:
        """One count of both gauges."""
        live = await self._store.sagas.sagas.count_live_by_type()
        active = dict.fromkeys(self._seen, 0) | live
        self._seen = tuple(active)
        if self.count is not None:
            self.count = SagaCount(active=active, pending=self.count.pending)
        pending = await self._store.sagas.dispatch.pending()
        self.count = SagaCount(active=active, pending=pending)

    async def run(self) -> None:
        while True:
            try:
                await self.sample_once()
            except asyncio.CancelledError:
                raise
            except Exception as error:
                log.warning("Sampling the saga gauges failed, keeping the last values: %s", error)
            await asyncio.sleep(self._interval)


def _keeps_start_key(definition: SagaDefinition, key: str, associations: Sequence[Association]) -> bool:
    return any(start_key(definition.name, association.key, association.value) == key for association in associations)


def _new_id() -> str:
    from snodra._ids import new_id

    return new_id()


async def _call_handler(
    fn: Callable[..., Awaitable[object]],
    instance: object,
    event: object,
    context: SagaContext,
) -> None:
    import inspect

    parameters = list(inspect.signature(fn).parameters.values())[1:]
    if len(parameters) >= 2:
        await fn(instance, event, context)
    else:
        await fn(instance, event)


async def _call_deadline(
    fn: Callable[..., Awaitable[object]],
    instance: object,
    payload: object | None,
    context: SagaContext,
    payload_type: type | None,
) -> None:
    import inspect

    parameters = list(inspect.signature(fn).parameters.values())[1:]
    if len(parameters) >= 2:
        await fn(instance, payload, context)
    elif len(parameters) == 1:
        # One parameter is the payload or the context; registration decided that from the (resolved) annotation.
        if payload_type is None:
            await fn(instance, context)
        else:
            await fn(instance, payload)
    else:
        await fn(instance)


def _describe(error: BaseException) -> str:
    root: BaseException = error
    seen: set[int] = set()
    while root.__cause__ is not None and id(root.__cause__) not in seen:
        seen.add(id(root))
        root = root.__cause__
    text = f"{type(root).__name__}: {root}"
    return text[:MAX_ERROR_CHARS]


__all__ = ["SagaCount", "SagaGaugeSampler", "SagaRuntime"]
