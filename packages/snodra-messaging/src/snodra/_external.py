"""The idempotent external-call adapter: one record per idempotency key, and the two reserved markers.

An idempotent handler is registered with :meth:`snodra.App.idempotent_command_handler` or
:meth:`snodra.App.idempotent_event_handler`. Each call is recorded in the message store's ``external_calls`` under its
key before the body runs. The key is the ``idempotency-key`` header, or what the handler's ``key`` function derives from
the decoded message and its :class:`snodra.MessageInfo`; a missing or blank key fails the call, naming the handler,
before any record or body. Keys are not set apart per handler: two handlers that derive the same key share one record.

- the first insert wins; a repeat after a success returns the first reply, a repeat after a permanent failure replays
  the stored error, and a repeat after an unknown outcome reports it again;
- a call still ``IN_PROGRESS`` within its lease asks the caller to come back (the retryable marker); a lapsed one is
  given up as ``UNKNOWN``, or taken over and run again with ``external_idempotent=True`` when the partner de-duplicates
  by the key;
- every settlement is conditional on the owner this call wrote, so a call whose lease ran out never overwrites the
  record of the call that took over, gave up, or reset it;
- the record's writes are their own, outside the caller's transaction: a rolled-back handler never forgets a call that
  happened. An event handler's body runs inside its processor's transaction, so each of its record writes takes a
  second store connection while that transaction holds the first.

A body that raises :class:`snodra.Retryable` resets the record (the relay owns the backoff); one that raises
:class:`snodra.UnknownOutcome` leaves it ``UNKNOWN``; any other failure is stored ``FAILED`` with ``HANDLER_ERROR`` and
its text, and replayed. A panic (a ``BaseException`` that is not an ``Exception``) is settled ``UNKNOWN`` and answered
with the unknown-outcome marker: the external system may have acted before the body died (SG-48).
The adapter never retries a call itself.

Cancellation and bounds. A body cancelled with its caller (``asyncio.CancelledError``) leaves the record
``IN_PROGRESS``: whether the external system was reached is unknown, and the record's lease decides. A marker the body
raises instead wins, and a timeout inside the body while the handler itself is not cancelled is an ordinary failure
(``FAILED``). The writes after the body (success, failure, reset, unknown) run in a task of their own that the caller's
cancellation does not cut short: a cancelled caller waits for that write, then its cancellation goes on. Every write of
the record, the ones that begin the call included, is bounded by the record's lease (``Timings.external_call_lease``):
a write that takes longer could not hold the record anyway. A begin that runs out of it fails the attempt (a plain
handler error, retried by a processor); a settlement that runs out of it is logged, or makes a success unrecorded.

The records never join the caller's transaction. The port's operations take no transaction and the official add-ons
commit each write on its own.

Each call is counted once (``Telemetry.external_call``) under the handler's registered name (its function's qualified
name, or the handled message's type for a callable that has none): ``replayed`` for a stored reply, ``succeeded`` once
the success is recorded, ``failed`` for a body's failure stored ``FAILED`` or a stored failure replayed, ``retryable``
for a body that asked for a later attempt, a call in flight, or a success a partner that de-duplicates may repeat, and
``unknown`` for a stored or given-up unknown outcome, a success that could not be recorded, or a panic. A body cancelled
with its caller, a store failure before the body and a record that kept changing count nothing.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#external-calls.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Final

from snodra._context import MessageInfo, current_message
from snodra._errors import HandlerError, Retryable, UnknownOutcome, is_retryable, is_unknown_outcome
from snodra._store import ExternalCall, ExternalCallStatus, ExternalCallStore, MessageStore, now_ms
from snodra._telemetry import NoTelemetry, Telemetry
from snodra._timings import Timings

if TYPE_CHECKING:
    from snodra._codec import Codec
    from snodra._events import EventHandler
    from snodra._registry import Handler

log = logging.getLogger(__name__)

IDEMPOTENCY_KEY_HEADER: Final = "idempotency-key"
"""The request header an idempotent handler's record is keyed by, unless the handler derives its key."""

MAX_BEGIN_ROUNDS: Final = 3
"""How often a call reads a record that keeps changing under it before it asks the caller to come back."""

IdempotencyKey = Callable[[Any, MessageInfo], str]
"""A plain function from the decoded message and its :class:`snodra.MessageInfo` to the call's idempotency key."""


@dataclass(frozen=True, slots=True)
class Idempotency:
    """How an idempotent event handler's call is keyed, and whether its partner de-duplicates by the key."""

    key: IdempotencyKey | None = None
    """The key function; ``None`` reads the ``idempotency-key`` header."""
    external_idempotent: bool = False
    """The partner de-duplicates by the key: a lapsed call is taken over rather than given up as unknown."""


def check_key_function(key: object) -> None:
    """Refuses a ``key=`` that is not a plain (synchronous) function of the message and its ``MessageInfo``."""
    if key is None:
        return
    if not callable(key):
        raise TypeError(f"key must be a function of the message and its MessageInfo returning the key, got {key!r}")
    call = key if inspect.isroutine(key) else type(key).__call__  # a function, or an object's __call__
    if inspect.iscoroutinefunction(call) or inspect.iscoroutinefunction(key):
        raise TypeError(
            f"key must be a plain function of the message and its MessageInfo, not an async one: {key!r} "
            "(the key is derived before the call's record is written)"
        )


@dataclass(slots=True)
class _Call:
    """One call of an idempotent handler: how it is named, its key and the owner token it wrote."""

    calls: ExternalCallStore
    what: str
    label: str
    key: str
    partner: bool
    handler: str
    """The handler's name on the metrics."""
    owner: str = ""
    cancelled: bool = False
    """The caller was cancelled while a record write after the body ran: raised once the bookkeeping is done."""


class IdempotentAdapter:
    """Runs idempotent command and event handlers under their external-call record."""

    def __init__(
        self,
        *,
        store: MessageStore | None,
        codec: Codec,
        timings: Timings,
        clock: Callable[[], int] = now_ms,
        telemetry: Telemetry | None = None,
    ) -> None:
        self._store = store
        self._codec = codec
        self._clock = clock
        self._timings = timings
        self._telemetry: Telemetry = NoTelemetry() if telemetry is None else telemetry

    async def call(self, handler: Handler, message: object) -> bytes:
        """The command handler's reply payload, from the body or from the record; raises its failure (markers
        included)."""
        return await self._run(
            what="command",
            label=handler.label,
            handler=_metric_name(handler.fn, handler.label, handler.type),
            key_function=handler.key,
            partner=handler.partner_idempotent,
            message=message,
            body=lambda: handler.fn(message),
            encode=self._codec.encode,
        )

    async def call_event(self, handler: EventHandler, message: object) -> None:
        """Runs the idempotent event handler's body once per key; raises its failure (markers included)."""
        idempotency = handler.idempotency
        if idempotency is None:
            await handler.fn(message)
            return
        await self._run(
            what="event handler",
            label=handler.label,
            handler=_metric_name(handler.fn, handler.label, handler.type),
            key_function=idempotency.key,
            partner=idempotency.external_idempotent,
            message=message,
            body=lambda: handler.fn(message),
            encode=_no_reply,
        )

    async def _run(
        self,
        *,
        what: str,
        label: str,
        handler: str,
        key_function: IdempotencyKey | None,
        partner: bool,
        message: object,
        body: Callable[[], Awaitable[object]],
        encode: Callable[[object], bytes],
    ) -> bytes:
        port = None if self._store is None else self._store.external
        if port is None:
            raise HandlerError(f"the idempotent {what} {label} needs the message store's external calls port")
        key = _key_of(what, label, key_function, message)
        call = _Call(port, what, label, key, partner, handler)
        replay = await self._begin(call)
        if replay is not None:
            self._count(call, "replayed")
            return replay
        try:
            result = await body()
        except asyncio.CancelledError:
            raise  # whether the external system was reached is unknown: the record stays IN_PROGRESS for its lease
        except BaseException as error:
            try:
                if isinstance(error, Exception):
                    await self._settle_failure(call, error)
                    raise
                # TODO(spec-gap): SG-48
                # A panic: the external system may have acted before the body died, so this is not a known FAILED.
                await self._mark_unknown(call)
                self._count(call, "unknown")
                raise UnknownOutcome(f"the idempotent {what} {label} panicked: {error}") from error
            finally:
                _raise_if_cancelled(call)
        try:
            return await self._succeed(call, result, encode)
        finally:
            _raise_if_cancelled(call)

    async def _succeed(self, call: _Call, result: object, encode: Callable[[object], bytes]) -> bytes:
        try:
            reply = encode(result)
        except Exception as error:
            raise await self._unrecorded(call, error) from error
        try:
            recorded = await self._settled(
                call, lambda: call.calls.succeed(call.key, call.owner, reply.decode(), self._now())
            )
        except Exception as error:
            raise await self._unrecorded(call, error) from error
        if not recorded:
            raise await self._lost(call)
        self._count(call, "succeeded")
        return reply

    def _count(self, call: _Call, outcome: str) -> None:
        self._telemetry.external_call(call.handler, outcome)

    def _now(self) -> int:
        return int(self._clock())

    @property
    def _bound(self) -> float:
        """The longest one write of the record may take: the record's lease."""
        return float(self._timings.external_call_lease)

    async def _begin(self, call: _Call) -> bytes | None:
        """Writes the call's owner into ``call``, or returns the stored reply; raises the record's answer."""
        bound = self._bound
        try:
            async with asyncio.timeout(bound) as within:
                return await self._begin_record(call)
        except (Retryable, UnknownOutcome, HandlerError):
            raise
        except asyncio.CancelledError:
            raise
        except TimeoutError as error:
            if within.expired():
                raise HandlerError(
                    f"the idempotent {call.what} {call.label} could not begin its call with key {call.key!r}: the "
                    f"message store did not answer within {bound:g} s"
                ) from error
            raise HandlerError(_text(error)) from error
        except Exception as error:
            # A store failure before the body has no marker: it is a plain permanent HANDLER_ERROR, never a retry.
            raise HandlerError(_text(error)) from error

    async def _begin_record(self, call: _Call) -> bytes | None:
        calls, key = call.calls, call.key
        lease_ms = int(self._timings.external_call_lease * 1000)
        for _ in range(MAX_BEGIN_ROUNDS):
            now = self._now()
            owner = str(uuid.uuid4())
            inserted = await calls.insert(
                ExternalCall(
                    key=key,
                    status=ExternalCallStatus.IN_PROGRESS,
                    attempts=1,
                    updated_at_ms=now,
                    lease_until_ms=now + lease_ms,
                    owner=owner,
                )
            )
            if inserted:
                call.owner = owner
                return None
            record = await calls.find(key)
            if record is None:
                continue  # reset or expired meanwhile: insert again
            if record.status is ExternalCallStatus.SUCCEEDED:
                return b"{}" if not record.reply else record.reply.encode()
            if record.status is ExternalCallStatus.FAILED:
                self._count(call, "failed")
                raise HandlerError(_stored_message(record))
            if record.status is ExternalCallStatus.UNKNOWN:
                self._count(call, "unknown")
                raise UnknownOutcome(_unknown_message(call))
            if record.status is not ExternalCallStatus.IN_PROGRESS:
                raise HandlerError(f"the external call record {key} has status {record.status}")
            if record.lease_until_ms is not None and record.lease_until_ms > now:
                self._count(call, "retryable")
                raise Retryable(f"the call with key {key!r} is already in progress ({call.what} {call.label})")
            if call.partner:
                taken = await calls.take_over(record, owner, now + lease_ms, now)
                if taken is not None:
                    call.owner = owner
                    return None
                continue  # another call changed the record: read it again
            if await calls.expire(record, now):
                self._count(call, "unknown")
                raise UnknownOutcome(_unknown_message(call))
            # The record changed since it was read: read it again rather than report an unknown outcome over it.
        raise Retryable(f"the call with key {key!r} kept changing under this call ({call.what} {call.label})")

    async def _settled[T](self, call: _Call, write: Callable[[], Awaitable[T]]) -> T:
        """One write of the record after the body, in a task of its own bounded by the lease: the caller's cancellation
        does not cut it short. A cancelled caller waits for it; ``call.cancelled`` says to raise the cancellation once
        the bookkeeping is done."""
        task = asyncio.create_task(_bounded(write, self._bound), name="snodra:external-call-record")
        while True:
            try:
                return await asyncio.shield(task)
            except asyncio.CancelledError:
                if task.cancelled():
                    raise  # the write itself was cancelled (the event loop is closing)
                call.cancelled = True
                if task.done():
                    return task.result()

    async def _settle_failure(self, call: _Call, error: Exception) -> None:
        """Stores the body's failure; its own errors are logged and never mask the body's. A reset or ``FAILED`` that
        could not be written is not counted; an unknown outcome always is (its record's lease settles it)."""
        if is_retryable(error):
            if await self._best_effort(call, lambda: call.calls.reset(call.key, call.owner), "reset"):
                self._count(call, "retryable")
        elif is_unknown_outcome(error):
            await self._mark_unknown(call)
            self._count(call, "unknown")
        else:
            stored = json.dumps({"code": "HANDLER_ERROR", "message": _describe(error)}, separators=(",", ":"))
            if await self._best_effort(
                call, lambda: call.calls.fail(call.key, call.owner, stored, self._now()), "FAILED"
            ):
                self._count(call, "failed")

    async def _mark_unknown(self, call: _Call) -> None:
        await self._best_effort(call, lambda: call.calls.mark_unknown(call.key, call.owner, self._now()), "UNKNOWN")

    async def _best_effort(self, call: _Call, write: Callable[[], Awaitable[bool]], what: str) -> bool:
        """``write``, logged when it matched nothing or failed; whether it ran without an error."""
        try:
            written = await self._settled(call, write)
            if not written:
                log.warning(
                    "The call with key %r (%s %s) no longer owns its record, so it is not %s",
                    call.key,
                    call.what,
                    call.label,
                    what,
                )
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning(
                "Could not record the %s of the call with key %r (%s %s)",
                what,
                call.key,
                call.what,
                call.label,
                exc_info=True,
            )
            return False
        return True

    async def _unrecorded(self, call: _Call, cause: BaseException) -> BaseException:
        """The body returned but its SUCCEEDED write cannot say so: unknown, or retryable for a partner."""
        log.error(
            "The call with key %r (%s %s) ran but its outcome could not be recorded: %s",
            call.key,
            call.what,
            call.label,
            _text(cause),
        )
        if call.partner:
            self._count(call, "retryable")
            return Retryable(
                f"the call with key {call.key!r} ({call.what} {call.label}) ran but its outcome could not be "
                "recorded; a repeat is safe because the partner de-duplicates by the key"
            )
        await self._mark_unknown(call)
        self._count(call, "unknown")
        return UnknownOutcome(
            f"the call with key {call.key!r} ({call.what} {call.label}) ran but its outcome could not be recorded"
        )

    async def _lost(self, call: _Call) -> BaseException:
        """The body returned but the record is no longer this call's."""
        log.warning(
            "The call with key %r (%s %s) ran but no longer owns its record: its lease ran out",
            call.key,
            call.what,
            call.label,
        )
        if call.partner:
            self._count(call, "retryable")
            return Retryable(
                f"the call with key {call.key!r} ({call.what} {call.label}) ran after its lease ran out and another "
                "call owns its record now; a repeat is safe because the partner de-duplicates by the key"
            )
        await self._mark_unknown(call)
        self._count(call, "unknown")
        return UnknownOutcome(
            f"the call with key {call.key!r} ({call.what} {call.label}) ran after its lease ran out and another call "
            "owns its record now"
        )


async def _bounded[T](write: Callable[[], Awaitable[T]], bound: float) -> T:
    """``write`` within ``bound`` seconds; a ``TimeoutError`` naming the bound after it."""
    try:
        async with asyncio.timeout(bound) as within:
            return await write()
    except TimeoutError as error:
        if within.expired():
            raise TimeoutError(f"the message store did not answer within {bound:g} s") from error
        raise


def _raise_if_cancelled(call: _Call) -> None:
    """Raises the caller's cancellation that arrived while a record write after the body ran."""
    if call.cancelled:
        call.cancelled = False
        raise asyncio.CancelledError


def _key_of(what: str, label: str, key_function: IdempotencyKey | None, message: object) -> str:
    """The call's key: the handler's key function over the message and its info, or the ``idempotency-key`` header.

    A key that is missing, blank, not text, or cannot be computed is a :class:`HandlerError` naming the handler."""
    info = current_message()
    if info is None:
        raise HandlerError(f"the idempotent {what} {label} runs outside a handler")
    if key_function is None:
        key = info.headers.get(IDEMPOTENCY_KEY_HEADER, "")
        if not key.strip():
            raise HandlerError(f"the idempotent {what} {label} needs an {IDEMPOTENCY_KEY_HEADER} header")
        return key
    try:
        value: object = key_function(message, info)
    except Exception as error:
        raise HandlerError(f"the idempotent {what} {label}: its key cannot be derived: {_describe(error)}") from error
    if inspect.isawaitable(value):
        close = getattr(value, "close", None)
        if callable(close):
            close()  # never awaited: no "never awaited" warning later
        raise HandlerError(
            f"the idempotent {what} {label}: its key function returned an awaitable; a key is derived by a plain "
            "function"
        )
    if not isinstance(value, str):
        raise HandlerError(f"the idempotent {what} {label}: its key must be text, got {type(value).__name__}")
    if not value.strip():
        raise HandlerError(f"the idempotent {what} {label}: its key is blank for this message")
    return value


def _metric_name(fn: object, label: str, message_type: str) -> str:
    """The handler's name on the metrics: its registered name when its function has a qualified name, else the handled
    message's type (a name made from the object's ``repr`` could change with every start)."""
    return label if isinstance(getattr(fn, "__qualname__", None), str) else message_type


def _no_reply(result: object) -> bytes:
    """What an event handler's call records as its reply: an event has none."""
    return b"{}"


def _stored_message(record: ExternalCall) -> str:
    """The message of a stored FAILED record, else a fallback naming the key."""
    if record.error:
        try:
            message = json.loads(record.error).get("message")
        except (ValueError, AttributeError):
            message = None
        if isinstance(message, str) and message:
            return message
    return f"the call with key {record.key!r} failed earlier"


def _unknown_message(call: _Call) -> str:
    return (
        f"the outcome of the call with key {call.key!r} is unknown: an earlier call of {call.what} {call.label} did "
        "not finish and the external system may have acted"
    )


def _describe(error: BaseException) -> str:
    text = str(error)
    return type(error).__name__ if not text else f"{type(error).__name__}: {text}"


def _text(error: BaseException) -> str:
    return str(error).strip() or type(error).__name__


__all__ = ["IDEMPOTENCY_KEY_HEADER", "Idempotency", "IdempotencyKey", "IdempotentAdapter", "check_key_function"]
