"""The saga dispatch relay: sends the entries a saga recorded, one saga at a time and in order.

A relay in every instance claims the dispatch lease of a saga, reads its first pending entry, sends it, and only then
moves to the next. A command is marked sent after its reply; an event is appended to the ordinary outbox and marked
sent in one transaction. A transient failure delays that saga only; a permanent one records the failure and a pending
notice, and the later entries are still sent. The relay also delivers those notices locally.

An event the outbox cannot take is given up as ``INVALID`` and counted (``Telemetry.saga_command_failure``), as is a
failure notice whose delivery is given up after its attempts.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#dispatching-what-a-saga-sends.
"""

from __future__ import annotations

import asyncio
import contextlib
import datetime as dt
import functools
import itertools
import logging
import random
import uuid
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import replace
from typing import Final, Literal

from snodra import _traceparent
from snodra._backoff import jitter
from snodra._codec import Codec
from snodra._durations import duration_text
from snodra._events import is_json_object
from snodra._eventstore import EventHeaders
from snodra._saga import SagaCommandFailed
from snodra._saga_failure import classify
from snodra._send import Sender
from snodra._store import (
    DispatchFailure,
    DispatchKind,
    FailureReason,
    InvalidMessage,
    MessageStore,
    OutboxEntry,
    SagaDispatchDocument,
    now_ms,
)
from snodra._telemetry import NoTelemetry, Telemetry
from snodra._timings import Timings
from snodra._versions import MalformedRecordedVersion, RequestVersions, recorded_version, recorded_versions

log = logging.getLogger(__name__)

MIN_RENEW_PERIOD: Final = 0.01
"""The shortest period of the lease renewal while a send runs (a third of the lease otherwise)."""

Outcome = Literal["sent", "wait", "next"]
"""What one entry's dispatch means for its saga's turn: ``sent`` and ``next`` go on to the saga's next entry, ``wait``
ends the turn (the entry is due again later)."""


class SagaDispatchRelay:
    """One instance's relay for the saga-side outbox and the failure notices."""

    def __init__(
        self,
        *,
        store: MessageStore,
        sender: Sender,
        codec: Codec,
        notice: Callable[[SagaCommandFailed, Mapping[str, str]], Awaitable[bool]],
        clock: Callable[[], int] = now_ms,
        timings: Timings,
        owner: str | None = None,
        telemetry: Telemetry | None = None,
    ) -> None:
        self._store = store
        self._telemetry: Telemetry = NoTelemetry() if telemetry is None else telemetry
        self._sender = sender
        self._codec = codec
        self._notice = notice
        self._clock = clock
        self._timings = timings
        self._owner = f"saga-relay-{uuid.uuid4()}" if owner is None else owner
        self._outbox_seq = itertools.count((self._clock() << 20) + 1)
        self._in_flight: set[str] = set()
        self._notices_in_flight: set[str] = set()
        self._tasks: set[asyncio.Task[None]] = set()
        self._notice_tasks: set[asyncio.Task[None]] = set()
        self._abandoned: set[asyncio.Task[None]] = set()
        self._workers = asyncio.Semaphore(max(1, timings.saga_dispatch_workers))
        self._running = False
        self._stopped = False
        self._loop_task: asyncio.Task[None] | None = None

    @property
    def owner(self) -> str:
        return self._owner

    def start(self) -> asyncio.Task[None]:
        """Starts the polling loop and returns its task."""
        self._running = True
        self._stopped = False
        self._loop_task = asyncio.create_task(self._loop(), name="snodra:saga-dispatch")
        return self._loop_task

    def stop(self) -> None:
        """Stops the polling loop and the sagas in flight, and their sends.

        A send in flight is cancelled and its attempt is not counted: the entry stays due and is sent again with the
        same idempotency key. The saga's lease is normally released as its turn ends (when the release itself fails it
        expires), so another instance may claim the entry and send it at once, while a handler that ignores the
        cancellation may still be running: every handler of a saga command must be idempotent by its
        ``idempotency-key``. A lease renewal of the stopped send ends with it."""
        self._running = False
        self._stopped = True
        if self._loop_task is not None:
            self._loop_task.cancel()
        for task in list(self._notice_tasks):
            task.cancel()
        for task in list(self._tasks):
            task.cancel()
        for task in list(self._abandoned):
            task.cancel()

    async def run_once(self, *, wait: bool = True) -> None:
        """One polling pass: delivers the due failure notices, then starts a worker for each due saga (at most
        ``saga_dispatch_workers`` of them work at once, the others wait for a worker).

        ``wait`` awaits the workers (the tests and a one-shot drain); the app's polling loop leaves them in flight so a
        slow send holds only its own saga and the next pass can start other sagas.
        """
        await self._drain_notices()
        now = self._clock()
        due = await self._store.sagas.dispatch.due_sagas(now, tuple(self._in_flight), self._timings.saga_dispatch_batch)
        for saga_id in due:
            if saga_id in self._in_flight or self._stopped:
                continue
            self._in_flight.add(saga_id)
            task = asyncio.create_task(self._run_saga(saga_id), name=f"snodra:saga-dispatch:{saga_id}")
            self._tasks.add(task)
            task.add_done_callback(functools.partial(self._finished, saga_id=saga_id))
        if wait:
            running = list(self._tasks) + list(self._notice_tasks)
            if running:
                await asyncio.gather(*running, return_exceptions=True)

    def _finished(self, task: asyncio.Task[None], *, saga_id: str) -> None:
        self._tasks.discard(task)
        self._in_flight.discard(saga_id)

    async def _loop(self) -> None:
        while self._running:
            try:
                await self.run_once(wait=False)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("the saga dispatch pass failed; the next pass retries")
            await asyncio.sleep(self._timings.saga_dispatch_poll)

    # ---- one saga's turn ------------------------------------------------------------------------

    def _lease_ms(self) -> int:
        return int(self._timings.saga_dispatch_lease * 1000)

    async def _run_saga(self, saga_id: str) -> None:
        async with self._workers:
            now = self._clock()
            if not await self._store.sagas.dispatch.claim_lease(saga_id, self._owner, now, now + self._lease_ms()):
                return
            try:
                while not self._stopped:
                    entry = await self._store.sagas.dispatch.next_pending(saga_id)
                    if entry is None:
                        break
                    if entry.next_attempt_at_ms is not None and entry.next_attempt_at_ms > self._clock():
                        break
                    if not await self._renew(saga_id):
                        log.warning("Lost the dispatch lease of saga %s while dispatching", saga_id)
                        break
                    if await self._dispatch_entry(entry) == "wait":
                        break
            except asyncio.CancelledError:
                raise
            except Exception as error:
                # The store is down, a mark failed: the entry is left as it is and due again at the next poll.
                log.warning("Dispatching saga %s failed, trying again at the next poll: %s", saga_id, error)
                log.debug("Dispatch failure of saga %s", saga_id, exc_info=True)
            finally:
                await self._release(saga_id)

    async def _renew(self, saga_id: str) -> bool:
        return await self._store.sagas.dispatch.renew_lease(saga_id, self._owner, self._clock() + self._lease_ms())

    async def _release(self, saga_id: str) -> None:
        try:
            await self._store.sagas.dispatch.release_lease(saga_id, self._owner)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.debug("Could not release the dispatch lease of saga %s (it expires): %s", saga_id, error)

    async def _keep_lease(self, saga_id: str) -> None:
        """The heartbeat of a live send: extends the lease so that it never lapses under a call that is still
        running."""
        period = max(self._timings.saga_dispatch_lease / 3, MIN_RENEW_PERIOD)
        while True:
            await asyncio.sleep(period)
            try:
                if not await self._renew(saga_id):
                    log.warning("Lost the dispatch lease of saga %s while a send was running", saga_id)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                log.debug("Could not renew the dispatch lease of saga %s: %s", saga_id, error)

    async def _dispatch_entry(self, entry: SagaDispatchDocument) -> Outcome:
        if entry.kind is DispatchKind.EVENT:
            return await self._dispatch_event(entry)
        return await self._dispatch_command(entry)

    # ---- events -------------------------------------------------------------------------------

    async def _dispatch_event(self, entry: SagaDispatchDocument) -> Outcome:
        """Appends the event to the outbox and marks it sent in one transaction. One the outbox can never take is given
        up as ``INVALID``; any other failure is the store's and leaves the entry for the next poll (an event entry is
        never given up for it, and has no notice)."""
        if not is_json_object(entry.payload.encode()):
            await self._invalid_event(entry, f"saga event {entry.id} ({entry.type_name}) is not a JSON object")
            return "next"
        try:
            headers = _event_headers(entry)
        except MalformedRecordedVersion as error:
            await self._invalid_event(entry, f"saga event {entry.id} ({entry.type_name}): {error}")
            return "next"
        outbox = OutboxEntry(
            id=str(uuid.uuid4()),
            type_name=entry.type_name,
            key=entry.routing_key,
            headers=headers,
            payload=entry.payload.encode(),
            created_at_ms=entry.created_at_ms,
            seq=next(self._outbox_seq),
        )
        try:
            async with self._store.transaction():
                await self._store.outbox.append(outbox)
                await self._store.sagas.dispatch.mark_dispatched(entry.id, self._clock())
        except InvalidMessage as error:
            await self._invalid_event(entry, str(error))
            return "next"
        return "sent"

    async def _invalid_event(self, entry: SagaDispatchDocument, message: str) -> None:
        """The backstop for an event entry the outbox cannot take: given up as ``INVALID``, counted and logged at
        error, with no notice (``SagaCommandFailed`` is about commands)."""
        now = self._clock()
        await self._store.sagas.dispatch.mark_failed(
            entry.id,
            DispatchFailure(
                attempts=None,
                reason=FailureReason.INVALID,
                message=message,
                failed_at_ms=now,
                notice_at_ms=None,
            ),
        )
        self._telemetry.saga_command_failure(entry.type_name, FailureReason.INVALID.value)
        log.error(
            "Saga %s event %s (%s) cannot be published, given up as INVALID: %s",
            entry.saga_id,
            entry.id,
            entry.type_name,
            message,
        )

    # ---- commands -----------------------------------------------------------------------------

    async def _dispatch_command(self, entry: SagaDispatchDocument) -> Outcome:
        sender_local = getattr(self._sender, "local", None)
        local = None if sender_local is None else sender_local.handler("command", entry.type_name)
        if local is None and not getattr(self._sender, "has_configured_hubs", True):
            await self._fail(entry, FailureReason.NO_HANDLER, f"No handler registered for '{entry.type_name}'")
            return "next"
        headers = _command_headers(entry)
        try:
            versions = _command_versions(entry)
        except MalformedRecordedVersion as error:
            # Never sent: a version that is no version cannot be passed on, nor guessed.
            await self._fail(entry, FailureReason.INVALID, f"saga command {entry.id} ({entry.type_name}): {error}")
            return "next"
        bound = self._send_bound(entry.type_name)
        keeper = asyncio.create_task(self._keep_lease(entry.saga_id), name="snodra:saga-dispatch:lease")
        try:
            await self._call_bound(entry.type_name, entry.payload.encode(), entry.routing_key, headers, versions, bound)
        except asyncio.CancelledError:
            raise
        except _Abandoned:
            return await self._retry_later(entry, f"no answer within {duration_text(bound)}: the call was abandoned")
        except Exception as error:
            classification = classify(error)
            if classification.transient:
                return await self._retry_later(entry, classification.message)
            await self._fail(entry, FailureReason(classification.reason), classification.message)
            return "next"
        finally:
            keeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await keeper
        await self._store.sagas.dispatch.mark_dispatched(entry.id, self._clock())
        return "sent"

    def _send_bound(self, type_: str) -> float:
        """How long the send of ``type_`` is waited for: the relay's send timeout for a local handler, and through the
        hub never less than the longest the call can take (see ``Sender.send_timeout_for``)."""
        timeout = self._timings.saga_dispatch_send_timeout
        bound_for = getattr(self._sender, "send_timeout_for", None)
        return timeout if bound_for is None else float(bound_for(type_, timeout))

    async def _call_bound(
        self,
        type_: str,
        payload: bytes,
        routing_key: str | None,
        headers: Mapping[str, str],
        versions: RequestVersions,
        bound: float,
    ) -> None:
        """Runs one send, bounded; a send that outlives the bound is cancelled and left behind, not awaited (a local
        handler may ignore the cancellation)."""
        task = asyncio.create_task(
            self._sender.call_payload(
                type_,
                payload,
                "command",
                routing_key=routing_key,
                headers=headers,
                retry=False,
                versions=versions,
            ),
            name="snodra:saga-dispatch:send",
        )
        try:
            done, _ = await asyncio.wait({task}, timeout=bound)
        except asyncio.CancelledError:
            self._abandon(task)
            raise
        if task not in done:
            self._abandon(task)
            raise _Abandoned
        await task

    def _abandon(self, task: asyncio.Task[None]) -> None:
        task.cancel()
        self._abandoned.add(task)
        task.add_done_callback(self._abandoned_done)

    def _abandoned_done(self, task: asyncio.Task[None]) -> None:
        """Retrieves an abandoned send's outcome so it never surfaces as an un-retrieved exception."""
        self._abandoned.discard(task)
        with contextlib.suppress(asyncio.CancelledError):
            error = task.exception()
            if error is not None:
                log.debug("an abandoned saga dispatch send ended with an error: %s", error)

    async def _retry_later(self, entry: SagaDispatchDocument, message: str) -> Outcome:
        """A transient failure: another attempt later (the saga's turn ends), or ``EXHAUSTED`` at the limit."""
        attempts = entry.attempts + 1
        max_attempts = self._timings.saga_dispatch_max_attempts
        if attempts >= max_attempts:
            await self._fail(
                entry,
                FailureReason.EXHAUSTED,
                f"gave up after {attempts} attempts, the last failure was: {message}",
                attempts=attempts,
            )
            return "next"
        now = self._clock()
        next_at = now + int(_wait(self._timings, attempts + 1) * 1000)
        await self._store.sagas.dispatch.schedule_retry(entry.id, attempts, next_at)
        log.warning(
            "Command %s (%s) failed attempt %d of %d, next at %s: %s",
            entry.id,
            entry.type_name,
            attempts,
            max_attempts,
            _instant(next_at),
            message,
        )
        return "wait"

    async def _fail(
        self,
        entry: SagaDispatchDocument,
        reason: FailureReason,
        message: str,
        *,
        attempts: int | None = None,
    ) -> None:
        """Gives the command up with a known outcome. The outcome is stored first, with a pending notice reserved for
        this instance for a lease, so nothing that goes wrong afterwards sends the command again; the notice is then
        delivered at once, and retried on its own when that fails."""
        now = self._clock()
        made = entry.attempts if attempts is None else attempts
        await self._store.sagas.dispatch.mark_failed(
            entry.id,
            DispatchFailure(
                attempts=made,
                reason=reason,
                message=message,
                failed_at_ms=now,
                notice_at_ms=now + self._lease_ms(),
            ),
        )
        log.warning(
            "Saga %s command %s (%s) failed with %s: %s",
            entry.saga_id,
            entry.id,
            entry.type_name,
            reason.value,
            message,
        )
        failed = replace(
            entry,
            attempts=made,
            failed_at_ms=now,
            failure_reason=reason,
            failure_message=message,
            notice_pending=True,
            notice_attempts=0,
        )
        await self._deliver_notice_quietly(failed)

    # ---- failure notices ----------------------------------------------------------------------

    async def _drain_notices(self) -> None:
        """Claims the due pending notices, each for this instance for a lease, and hands each to a worker of its own (at
        most a batch per pass), so a slow notice handler holds one worker and not the poll."""
        if self._stopped:
            return
        claimed_count = 0
        while claimed_count < self._timings.saga_dispatch_batch:
            now = self._clock()
            claimed = await self._store.sagas.dispatch.claim_due_notice(now, now + self._lease_ms())
            if claimed is None:
                return
            if claimed.id in self._notices_in_flight:
                # Its claim moved its next time a lease ahead, so the next claim is another notice: no slot spent.
                continue
            task = asyncio.create_task(self._run_notice(claimed), name=f"snodra:saga-notice:{claimed.id}")
            self._notice_tasks.add(task)
            task.add_done_callback(self._notice_tasks.discard)
            claimed_count += 1

    async def _run_notice(self, entry: SagaDispatchDocument) -> None:
        """Delivers one claimed notice on a worker of the pool."""
        async with self._workers:
            await self._deliver_notice_quietly(entry)

    async def _deliver_notice_quietly(self, entry: SagaDispatchDocument) -> None:
        """Delivers the notice; a failure of the store to settle it leaves it pending, delivered again when its claim
        lapses (its dedupe id makes that harmless)."""
        self._notices_in_flight.add(entry.id)
        try:
            await self._deliver_notice(entry)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            log.warning(
                "The failure notice of %s could not be settled in the store; it is delivered again when its claim "
                "expires: %s",
                entry.id,
                error,
            )
        finally:
            self._notices_in_flight.discard(entry.id)

    async def _deliver_notice(self, entry: SagaDispatchDocument) -> None:
        # The pending notice of an event entry (none is recorded any more) is only cleared: the notice is about
        # commands.
        if entry.kind is DispatchKind.EVENT or entry.failure_reason is None:
            await self._store.sagas.dispatch.clear_notice(entry.id)
            return
        notice = SagaCommandFailed(
            saga_id=entry.saga_id,
            command_type=entry.type_name,
            idempotency_key=entry.id,
            reason=entry.failure_reason.value,
            message=entry.failure_message or "",
        )
        headers = {"correlation-id": entry.headers.get("correlation-id") or entry.id}
        failure: BaseException | None = None
        try:
            taken = await self._notice(notice, headers)
        except asyncio.CancelledError:
            raise
        except Exception as error:
            taken, failure = False, error
        if taken:
            await self._store.sagas.dispatch.clear_notice(entry.id)
            return
        why = "it was not taken" if failure is None else f"{type(failure).__name__}: {failure}"
        attempts = (entry.notice_attempts or 0) + 1
        max_attempts = self._timings.saga_notice_max_attempts
        if attempts >= max_attempts:
            self._telemetry.saga_command_failure(notice.command_type, notice.reason)
            log.error(
                "Gave up delivering SagaCommandFailed for saga %s command %s (%s, %s) after %d attempts; the saga may "
                "have applied it (its stage runs even when an ordinary handler fails), but the delivery kept failing: "
                "%s",
                entry.saga_id,
                entry.id,
                entry.type_name,
                notice.reason,
                attempts,
                why,
            )
            await self._store.sagas.dispatch.clear_notice(entry.id)
            return
        next_at = self._clock() + int(_wait(self._timings, attempts + 1) * 1000)
        await self._store.sagas.dispatch.schedule_notice_retry(entry.id, attempts, next_at)
        log.warning(
            "Delivering SagaCommandFailed for command %s failed attempt %d of %d, next at %s: %s",
            entry.id,
            attempts,
            max_attempts,
            _instant(next_at),
            why,
        )


class _Abandoned(Exception):
    """A send outlived its bound: it was cancelled and left behind."""


def _instant(ms: int) -> str:
    return dt.datetime.fromtimestamp(ms / 1000, dt.UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def _wait(timings: Timings, attempt: int) -> float:
    base = min(
        timings.saga_dispatch_initial_backoff * 2 ** max(0, attempt - 2),
        timings.saga_dispatch_max_backoff,
    )
    return jitter(base, timings.saga_dispatch_max_backoff, random.random())


def _event_headers(entry: SagaDispatchDocument) -> dict[str, str]:
    headers = {
        EventHeaders.CORRELATION_ID: entry.headers.get("correlation-id") or entry.id,
        EventHeaders.SCHEMA_VERSION: str(recorded_version(entry.headers)),
    }
    traceparent = entry.headers.get("traceparent")
    if traceparent is not None and _traceparent.valid(traceparent):
        headers[EventHeaders.TRACEPARENT] = traceparent
    return headers


def _command_versions(entry: SagaDispatchDocument) -> RequestVersions:
    """The versions the saga recorded with the command, each read on its own: an absent one (an entry stored before they
    existed) reads as 1, a malformed one raises :class:`MalformedRecordedVersion`."""
    return recorded_versions(entry.headers)


def _command_headers(entry: SagaDispatchDocument) -> dict[str, str]:
    """The headers of the relayed command besides its versions: the stored version headers are never passed on as caller
    headers (:func:`_command_versions` forwards them as the request's versions)."""
    headers = {
        "idempotency-key": entry.id,
        "saga-id": entry.saga_id,
        "correlationId": entry.headers.get("correlation-id") or entry.id,
    }
    traceparent = entry.headers.get("traceparent")
    if traceparent is not None and _traceparent.valid(traceparent):
        headers["traceparent"] = traceparent
    return headers


__all__ = ["SagaDispatchRelay"]
