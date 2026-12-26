"""The telemetry interface and the default no-op telemetry."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Iterator, Mapping
from contextlib import AbstractContextManager, contextmanager, nullcontext
from dataclasses import dataclass, field
from typing import Any, Final, Protocol

from snodra._errors import (
    DecodeError,
    ErrorCode,
    HubError,
    InvalidRequest,
    NeverSent,
    OutcomeUnknown,
    ReservedHeader,
)

_log = logging.getLogger("snodra.telemetry")

OTHER_TYPE: Final = "other"
"""The ``type`` of a consumed record whose type the processor does not handle (or that has none): it keeps the label
set bounded."""

CONSUMED_OUTCOMES: Final = ("handled", "duplicate", "skipped", "failed", "parked")
"""The final outcomes of a record in one event processor (:meth:`Telemetry.event_consumed`)."""

PROCESSOR_STATES: Final = ("starting", "running", "paused", "failing", "stopped")
"""The states of an event processor (:attr:`ProcessorGauges.state`), as the hub names them."""

SAGA_EVENT_OUTCOMES: Final = ("handled", "no_match", "conflict", "parked")
"""The outcomes of one event for one saga type (:meth:`Telemetry.saga_event`)."""

EXTERNAL_CALL_OUTCOMES: Final = ("succeeded", "replayed", "failed", "retryable", "unknown")
"""How one call of an idempotent handler ended (:meth:`Telemetry.external_call`)."""


@dataclass(frozen=True)
class ProcessorGauges:
    """One started event processor's gauges, as its status last reported them."""

    processor: str
    """The processor's name."""

    state: str
    """Its state, one of :data:`PROCESSOR_STATES`."""

    lag: Mapping[str, int]
    """Every segment assigned to this instance with its lag: the records not acknowledged yet, ``-1`` when unknown."""

    dead_letters: int
    """Its dead letters in mode ``collection`` as last counted, 0 in the other modes."""


@dataclass(frozen=True)
class Gauges:
    """The gauges of an app at one moment, read from memory only."""

    handlers_in_flight: int
    """Incoming requests from the hubs currently being handled or waiting for a handler permit."""

    connected_hubs: int
    """Hubs with an acknowledged stream."""

    outbox_counted: bool = False
    """Whether the outbox relay has counted the outbox (only for a telemetry whose ``counts_outbox`` is true, and only
    while the relay runs): the two outbox gauges mean nothing before."""

    outbox_pending: int = 0
    """The outbox entries neither sent nor given up, whichever instance holds them, as the relay last counted them."""

    outbox_oldest_age: float = 0.0
    """The age in seconds of the oldest of them now, from its creation time as the relay last read it; 0 when none."""

    processors: tuple[ProcessorGauges, ...] = field(default=())
    """Every processor this instance started, as last sampled."""

    sagas_counted: bool = False
    """Whether the saga gauges were counted (only in an app with sagas and for a telemetry whose ``counts_sagas`` is
    true): :attr:`sagas_active` and :attr:`saga_dispatch_pending` mean nothing before."""

    sagas_active: Mapping[str, int] = field(default_factory=dict)
    """The live (not ended) saga instances per saga type, whichever instance runs them, as last counted: every saga type
    of the app, 0 when none."""

    saga_dispatch_pending: int = 0
    """The commands and events saga handlers recorded that are neither dispatched nor given up, as last counted."""

    deadlines_due: Mapping[str, int] = field(default_factory=dict)
    """The scheduled deadlines past their due time per deadline name, as the scheduler last counted them (only for a
    telemetry whose ``counts_sagas`` is true); a name counted once stays, at 0 when none is overdue."""


@dataclass(frozen=True)
class Handling:
    """Describes a request a handler is about to handle."""

    type: str
    """The message type, for example ``orders.PlaceOrder``."""

    kind: str
    """``command`` or ``query``."""

    traceparent: str | None
    """The request's incoming traceparent header when valid, else None."""

    tracestate: str | None
    """The request's incoming tracestate header, only when traceparent is valid."""


class Telemetry(Protocol):
    """Where the library reports request timings, token fetches, certificate rotations, credentials refreshes, hub
    notices, gauges and request handling."""

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        """One call: from the call to its result with every retry included.

        Not reported for in-process calls, calls whose options refuse, or calls cancelled by the caller.
        """

    def token_fetched(self, result: str) -> None:
        """One access token fetch by client credentials: ``ok``, ``http_error``, ``oauth_error``, ``io_error``, or
        ``bad_response``."""

    def certificate_rotated(self) -> None:
        """A client certificate pair presented to a hub after another one before it."""

    def credentials_refresh_sent(self) -> None:
        """A credentials refresh frame written to a hub stream."""

    def notice_received(self, kind: str, type_: str) -> None:
        """A hub sent a notice about a contract this instance uses (``ServerMessage.notice``): ``kind`` is
        ``deprecated``, ``incompatible``, or ``unknown`` for a kind a later hub added; ``type_`` is the contract's
        message type. Every notice is reported, also the ones the log line skips."""

    def observe_gauges(self, read: Callable[[], Gauges]) -> None:
        """Called once by :meth:`snodra.App.start`, under no library lock. read returns the current gauges."""

    def handling(self, h: Handling) -> AbstractContextManager[None]:
        """Context manager around the execution of a handler."""

    def inject(self, headers: dict[str, str]) -> None:
        """Injects trace context into headers about to be sent (may set ``traceparent`` and ``tracestate``)."""

    def outbox_published(self, outcome: str) -> None:
        """One send attempt of the outbox relay: ``ok`` when the event store took the event, else ``failed`` (a
        refusal, a failure, no answer in time, or a send cut by the shutdown)."""

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        """One record's final outcome in one event processor, once per record: ``handled``, ``duplicate``,
        ``skipped``, ``failed`` or ``parked`` (:data:`CONSUMED_OUTCOMES`). ``type_`` is the record's type when the
        processor handles it, else :data:`OTHER_TYPE`."""

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        """One attempt of a processor's handlers for a delivered record (its transaction, marker and handlers),
        whether the handlers ran, failed or found the marker."""

    @property
    def counts_outbox(self) -> bool:
        """Whether the outbox gauges are wanted: the relay then counts the outbox in the message store, at most every
        5 seconds (two queries). Read once, when the relay starts."""

    def saga_started(self, type_: str) -> None:
        """A saga instance of ``type_`` was created, once its event's transaction committed."""

    def saga_ended(self, type_: str) -> None:
        """A saga instance of ``type_`` ended (by an event or a deadline), once its transaction committed."""

    def saga_event(self, type_: str, outcome: str) -> None:
        """One event for one saga type: ``handled`` or ``no_match`` once committed, ``conflict`` for each attempt that
        lost the instance's optimistic lock (the last one is then parked), ``parked`` once the event is parked
        (:data:`SAGA_EVENT_OUTCOMES`). A duplicate counts nothing."""

    def deadline_fired(self, name: str) -> None:
        """A deadline named ``name`` ran its handler, once its transaction committed."""

    def external_call(self, handler: str, outcome: str) -> None:
        """How one call of an idempotent handler ended: ``succeeded``, ``replayed``, ``failed``, ``retryable`` or
        ``unknown`` (:data:`EXTERNAL_CALL_OUTCOMES`). ``handler`` is the handler's registered name. A body cancelled
        with its caller counts nothing."""

    def saga_command_failure(self, command_type: str, reason: str) -> None:
        """A saga command failure nobody took: its ``SagaCommandFailed`` notice was taken by nothing in the service (no
        ordinary handler and no live saga instance), or its delivery was given up after its attempts; ``reason`` is the
        notice's reason (its wire value). Also a saga's event the outbox can never take: ``command_type`` is then the
        event's type and ``reason`` ``INVALID``."""

    @property
    def counts_sagas(self) -> bool:
        """Whether the saga gauges are wanted: an app with sagas then counts the live instances and the pending dispatch
        entries every 15 seconds (two queries), and the deadline scheduler counts the overdue deadlines after a poll
        (one query). Read once, when the app starts its sagas."""


class NoTelemetry:
    """The default :class:`Telemetry`: reports nothing, allocates nothing and reads no clock.

    Subclass it to implement only some methods.
    """

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        pass

    def token_fetched(self, result: str) -> None:
        pass

    def certificate_rotated(self) -> None:
        pass

    def credentials_refresh_sent(self) -> None:
        pass

    def notice_received(self, kind: str, type_: str) -> None:
        pass

    def observe_gauges(self, read: Callable[[], Gauges]) -> None:
        pass

    def handling(self, h: Handling) -> AbstractContextManager[None]:
        return nullcontext()

    def inject(self, headers: dict[str, str]) -> None:
        pass

    def outbox_published(self, outcome: str) -> None:
        pass

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        pass

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        pass

    counts_outbox: bool = False
    """No outbox gauges: the relay never counts the outbox."""

    def saga_started(self, type_: str) -> None:
        pass

    def saga_ended(self, type_: str) -> None:
        pass

    def saga_event(self, type_: str, outcome: str) -> None:
        pass

    def deadline_fired(self, name: str) -> None:
        pass

    def external_call(self, handler: str, outcome: str) -> None:
        pass

    def saga_command_failure(self, command_type: str, reason: str) -> None:
        pass

    counts_sagas: bool = False
    """No saga gauges: nothing counts the sagas, the dispatch entries or the overdue deadlines."""


def _ignore(*args: object) -> None:
    """The stand-in for a hook the telemetry does not implement."""


def _no_handling(h: Handling) -> AbstractContextManager[None]:
    return nullcontext()


class _GuardedTelemetry:
    """Wraps a :class:`Telemetry` implementation so that exceptions raised by it are logged and never propagate
    to crash callers, read loops, handlers, or token renewals.

    Each hook is looked up once: a telemetry written against an older interface (one that does not subclass
    :class:`NoTelemetry`) gets one warning per hook it lacks, and the hook is not called. A missing ``counts_outbox``
    or ``counts_sagas`` reads as false, silently: the outbox or the sagas are then not counted."""

    def __init__(self, inner: Telemetry) -> None:
        self._inner = inner
        self._request_done: Callable[[str, str, str, float], None] = self._hook("request_done", _ignore)
        self._token_fetched: Callable[[str], None] = self._hook("token_fetched", _ignore)
        self._certificate_rotated: Callable[[], None] = self._hook("certificate_rotated", _ignore)
        self._credentials_refresh_sent: Callable[[], None] = self._hook("credentials_refresh_sent", _ignore)
        self._notice_received: Callable[[str, str], None] = self._hook("notice_received", _ignore)
        self._observe_gauges: Callable[[Callable[[], Gauges]], None] = self._hook("observe_gauges", _ignore)
        self._inject: Callable[[dict[str, str]], None] = self._hook("inject", _ignore)
        self._handling: Callable[[Handling], AbstractContextManager[None]] = self._hook("handling", _no_handling)
        self._outbox_published: Callable[[str], None] = self._hook("outbox_published", _ignore)
        self._event_consumed: Callable[[str, str, str], None] = self._hook("event_consumed", _ignore)
        self._event_handled: Callable[[str, str, float], None] = self._hook("event_handled", _ignore)
        self._saga_started: Callable[[str], None] = self._hook("saga_started", _ignore)
        self._saga_ended: Callable[[str], None] = self._hook("saga_ended", _ignore)
        self._saga_event: Callable[[str, str], None] = self._hook("saga_event", _ignore)
        self._deadline_fired: Callable[[str], None] = self._hook("deadline_fired", _ignore)
        self._external_call: Callable[[str, str], None] = self._hook("external_call", _ignore)
        self._saga_command_failure: Callable[[str, str], None] = self._hook("saga_command_failure", _ignore)

    def _hook(self, name: str, default: Callable[..., Any]) -> Callable[..., Any]:
        try:
            hook = getattr(self._inner, name, None)
        except Exception:
            _log.warning("reading telemetry.%s failed: it is not called", name, exc_info=True)
            return default
        if callable(hook):
            found: Callable[..., Any] = hook
            return found
        _log.warning("the telemetry %s has no %s: it is not called", type(self._inner).__name__, name)
        return default

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        try:
            self._request_done(kind, type_, outcome, seconds)
        except Exception:
            _log.warning("telemetry.request_done failed", exc_info=True)

    def token_fetched(self, result: str) -> None:
        try:
            self._token_fetched(result)
        except Exception:
            _log.warning("telemetry.token_fetched failed", exc_info=True)

    def certificate_rotated(self) -> None:
        try:
            self._certificate_rotated()
        except Exception:
            _log.warning("telemetry.certificate_rotated failed", exc_info=True)

    def credentials_refresh_sent(self) -> None:
        try:
            self._credentials_refresh_sent()
        except Exception:
            _log.warning("telemetry.credentials_refresh_sent failed", exc_info=True)

    def notice_received(self, kind: str, type_: str) -> None:
        try:
            self._notice_received(kind, type_)
        except Exception:
            _log.warning("telemetry.notice_received failed", exc_info=True)

    def observe_gauges(self, read: Callable[[], Gauges]) -> None:
        def safe_read() -> Gauges:
            try:
                return read()
            except Exception:
                _log.warning("Reading gauges failed", exc_info=True)
                return Gauges(handlers_in_flight=0, connected_hubs=0)

        try:
            self._observe_gauges(safe_read)
        except Exception:
            _log.warning("telemetry.observe_gauges failed", exc_info=True)

    def inject(self, headers: dict[str, str]) -> None:
        try:
            self._inject(headers)
        except Exception:
            _log.warning("telemetry.inject failed", exc_info=True)

    def outbox_published(self, outcome: str) -> None:
        try:
            self._outbox_published(outcome)
        except Exception:
            _log.warning("telemetry.outbox_published failed", exc_info=True)

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        try:
            self._event_consumed(processor, type_, outcome)
        except Exception:
            _log.warning("telemetry.event_consumed failed", exc_info=True)

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        try:
            self._event_handled(processor, type_, seconds)
        except Exception:
            _log.warning("telemetry.event_handled failed", exc_info=True)

    def saga_started(self, type_: str) -> None:
        try:
            self._saga_started(type_)
        except Exception:
            _log.warning("telemetry.saga_started failed", exc_info=True)

    def saga_ended(self, type_: str) -> None:
        try:
            self._saga_ended(type_)
        except Exception:
            _log.warning("telemetry.saga_ended failed", exc_info=True)

    def saga_event(self, type_: str, outcome: str) -> None:
        try:
            self._saga_event(type_, outcome)
        except Exception:
            _log.warning("telemetry.saga_event failed", exc_info=True)

    def deadline_fired(self, name: str) -> None:
        try:
            self._deadline_fired(name)
        except Exception:
            _log.warning("telemetry.deadline_fired failed", exc_info=True)

    def external_call(self, handler: str, outcome: str) -> None:
        try:
            self._external_call(handler, outcome)
        except Exception:
            _log.warning("telemetry.external_call failed", exc_info=True)

    def saga_command_failure(self, command_type: str, reason: str) -> None:
        try:
            self._saga_command_failure(command_type, reason)
        except Exception:
            _log.warning("telemetry.saga_command_failure failed", exc_info=True)

    @property
    def counts_outbox(self) -> bool:
        try:
            return bool(getattr(self._inner, "counts_outbox", False))
        except Exception:
            _log.warning("telemetry.counts_outbox failed", exc_info=True)
            return False

    @property
    def counts_sagas(self) -> bool:
        try:
            return bool(getattr(self._inner, "counts_sagas", False))
        except Exception:
            _log.warning("telemetry.counts_sagas failed", exc_info=True)
            return False

    @contextmanager
    def handling(self, h: Handling) -> Iterator[None]:
        cm: AbstractContextManager[None] | None = None
        try:
            cm = self._handling(h)
        except Exception:
            _log.warning("telemetry.handling failed", exc_info=True)

        if cm is None:
            yield
            return

        try:
            cm.__enter__()
        except Exception:
            _log.warning("telemetry.handling.__enter__ failed", exc_info=True)
            yield
            return

        exc: BaseException | None = None
        try:
            yield
        except BaseException as e:
            exc = e
            raise
        finally:
            try:
                if exc is not None:
                    cm.__exit__(type(exc), exc, exc.__traceback__)
                else:
                    cm.__exit__(None, None, None)
            except Exception:
                _log.warning("telemetry.handling.__exit__ failed", exc_info=True)


def request_outcome(exc: BaseException | None) -> str | None:
    """The outcome label of a request that ended with exc (None on success -> ``ok``).

    Returns None when the caller cancelled the request: a caller cancellation records nothing.
    """
    if exc is None:
        return "ok"
    if isinstance(exc, asyncio.CancelledError):
        return None
    if isinstance(exc, HubError):
        match exc.code:
            case ErrorCode.NO_HANDLER:
                return "no_handler"
            case ErrorCode.TIMEOUT:
                return "timeout"
            case ErrorCode.HANDLER_DISCONNECTED:
                return "handler_disconnected"
            case ErrorCode.RESOURCE_EXHAUSTED:
                return "resource_exhausted"
            case ErrorCode.HANDLER_ERROR:
                return "handler_error"
            case ErrorCode.UNAUTHENTICATED | ErrorCode.PERMISSION_DENIED:
                return "denied"
            case ErrorCode.INVALID_REQUEST:
                return "invalid_request"
            case ErrorCode.CANCELLED:
                return "cancelled"
            case _:
                return "handler_error"
    if isinstance(exc, (DecodeError, InvalidRequest, ReservedHeader)):
        return "invalid_request"
    if isinstance(exc, TimeoutError):
        return "timeout"
    if isinstance(exc, (NeverSent, OutcomeUnknown)):
        return "unavailable"
    return "error"
