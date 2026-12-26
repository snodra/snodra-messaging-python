"""Hub notices (``ServerMessage.notice``): a hub with the snodra-catalog add-on tells the instance something about a
contract it uses (deprecated, incompatible with its type's compatibility policy). Informational: the instance logs it,
counts it and keeps working.

A stream logs each one at WARN once per (kind, type, payload version, response version, event), before its
``RegisterAck`` as after it (the hub sends one at most once per contract per session per hour), counts it
(:meth:`snodra.Telemetry.notice_received`) and queues it for the app's ``on_notice`` callback. The callback runs on a
thread of its own (``snodra:notices``), one notice at a time in arrival order over every hub, never on the event loop:
one that blocks holds up only the notices behind it, and one that raises is logged and the next notice is delivered as
usual. :meth:`snodra.App.shutdown` waits at most :data:`NOTICE_DRAIN_TIMEOUT` for the queued notices; past it no
callback starts any more (one already running is not interrupted) and the notices left are dropped (logged at debug
with their count).
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import threading
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Final

from snodra._durations import duration_text
from snodra._errors import ConfigurationError
from snodra._hubpb import hub_pb2

log = logging.getLogger(__name__)

NOTICE_DRAIN_TIMEOUT: Final = 1.0
"""How long the shutdown waits, in seconds, for the callback of the queued notices."""


class NoticeKind(StrEnum):
    """What a hub notice is about (``Notice.kind``). A later release may name a kind a later hub adds; until then it is
    :attr:`UNKNOWN`."""

    DEPRECATED = "deprecated"
    """A contract this instance sends, serves or consumes is deprecated."""

    INCOMPATIBLE = "incompatible"
    """A contract this instance registered breaks its type's compatibility policy."""

    UNKNOWN = "unknown"
    """A kind this library does not know (a later hub), or none."""


_KINDS: Final = {
    hub_pb2.NOTICE_KIND_DEPRECATED: NoticeKind.DEPRECATED,
    hub_pb2.NOTICE_KIND_INCOMPATIBLE: NoticeKind.INCOMPATIBLE,
}


@dataclass(frozen=True)
class Notice:
    """What a hub told this instance about a contract it uses (see ``App(on_notice=...)``)."""

    kind: NoticeKind
    type: str
    """The contract's message type."""
    payload_version: int
    response_version: int
    """0 for an event contract."""
    event: bool
    """True for an event contract."""
    message: str
    """The hub's human-readable text."""
    retire_at: datetime | None
    """When the contract is retired (UTC); None without a retirement date."""
    hub_id: str
    """The hub that sent it: its ``RegisterAck.hub_id``, or its address (host:port) before the stream's
    ``RegisterAck``."""


def contract_of(n: Notice) -> str:
    """The contract as the log line names it: ``event <type> v<n>``, or ``<type> v<n> (response v<m>)``."""
    if n.event:
        return f"event {n.type} v{n.payload_version}"
    return f"{n.type} v{n.payload_version} (response v{n.response_version})"


MAX_RETIRE_AT_MS: Final = 253_402_300_799_999
"""9999-12-31T23:59:59.999Z in epoch milliseconds: a later ``retire_at_ms`` is no retirement date, as in every
library."""

_EPOCH: Final = datetime(1970, 1, 1, tzinfo=UTC)


def notice_of(n: hub_pb2.Notice, hub_id: str) -> Notice:
    """The notice of the frame n from the hub hub_id: a kind this library does not know, UNSPECIFIED included, is
    :attr:`NoticeKind.UNKNOWN`, and a ``retire_at_ms`` of 0 or less, or past 9999-12-31T23:59:59.999Z
    (:data:`MAX_RETIRE_AT_MS`), is no retirement date."""
    retire_at = None
    if 0 < n.retire_at_ms <= MAX_RETIRE_AT_MS:
        # Exact milliseconds: a float of seconds loses the last one near year 9999.
        retire_at = _EPOCH + timedelta(milliseconds=n.retire_at_ms)
    return Notice(
        kind=_KINDS.get(n.kind, NoticeKind.UNKNOWN),
        type=n.type,
        payload_version=n.payload_version,
        response_version=n.response_version,
        event=n.event,
        message=n.message,
        retire_at=retire_at,
        hub_id=hub_id,
    )


NoticeKey = tuple[NoticeKind, str, int, int, bool]
"""(kind, type, payload version, response version, event): what a stream logs a notice once per."""


def notice_key(n: Notice) -> NoticeKey:
    """What a stream logs a notice once per."""
    return (n.kind, n.type, n.payload_version, n.response_version, n.event)


def rfc3339(at: datetime) -> str:
    """at in UTC, RFC 3339 with milliseconds."""
    return at.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S") + f".{at.microsecond // 1000:03d}Z"


def log_line(n: Notice) -> str:
    """The WARN line of a notice: the hub, the kind, the contract and the hub's message."""
    article = "an" if n.kind.value[0] in "aeiou" else "a"
    retires = "" if n.retire_at is None else f" (retires at {rfc3339(n.retire_at)})"
    return f"Hub {n.hub_id} sent {article} {n.kind.value} notice for {contract_of(n)}: {n.message}{retires}"


def check_callback(callback: object) -> None:
    """Refuses an ``on_notice`` that is not a plain function (a coroutine function would never run)."""
    if (
        not callable(callback)
        or inspect.iscoroutinefunction(callback)
        or inspect.iscoroutinefunction(getattr(callback, "__call__", None))  # noqa: B004 (an async __call__, not a callable test)
    ):
        raise ConfigurationError(
            f"on_notice must be a plain (not async) function taking a snodra.Notice, got {callback!r}"
        )


class NoticeLane:
    """Delivers the notices to the callback from one daemon thread, started by the first notice (see the module
    docstring). A thread rather than a task on the event loop: the callback is a plain function, and one that blocks
    must not hold the loop (the heartbeats, the handlers) up."""

    def __init__(self, callback: Callable[[Notice], None] | None) -> None:
        self._callback = callback
        self._lock = threading.Condition()
        self._queue: deque[Notice] = deque()
        self._closed = False
        """Nothing is queued any more."""
        self._stopped = False
        """No callback starts any more."""
        self._in_call = False
        """A callback was committed to, under the lock that found the lane not stopped, and has not returned: only
        library code runs between that and the call, so such a callback counts as started."""
        self._thread: threading.Thread | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._done: asyncio.Event | None = None
        """Set, on the loop, once the thread returned."""

    def received(self, n: Notice) -> None:
        """Queues n for the callback, on the event loop; never blocks. Nothing is queued without a callback or once the
        lane is closed."""
        if self._callback is None:
            return
        with self._lock:
            # Closed, or the thread ended on a BaseException the callback raised (it propagates, as elsewhere).
            if self._closed or (self._thread is not None and not self._thread.is_alive()):
                return
            self._queue.append(n)
            if self._thread is None:
                self._loop = asyncio.get_running_loop()
                self._done = asyncio.Event()
                self._thread = threading.Thread(target=self._deliver, name="snodra:notices", daemon=True)
                self._thread.start()
            self._lock.notify_all()

    def _deliver(self) -> None:
        """The lane's thread: one notice at a time until the lane is closed and empty, or stopped."""
        callback = self._callback
        assert callback is not None
        try:
            while True:
                with self._lock:
                    while not self._queue and not self._closed and not self._stopped:
                        self._lock.wait()
                    if self._stopped or not self._queue:
                        return
                    n = self._queue.popleft()
                    # Decided under the lock close takes to stop the lane: a callback is either committed to here,
                    # before the stop, or never called.
                    self._in_call = True
                try:
                    callback(n)
                except Exception:
                    log.warning(
                        "A hub notice callback failed on the %s notice for %s; the next notice is delivered as usual",
                        n.kind.value,
                        contract_of(n),
                        exc_info=True,
                    )
                finally:
                    with self._lock:
                        self._in_call = False
        finally:
            loop, done = self._loop, self._done
            if loop is not None and done is not None:
                with contextlib.suppress(RuntimeError):  # the loop is closed: nobody waits any more
                    loop.call_soon_threadsafe(done.set)

    async def close(self, bound: float = NOTICE_DRAIN_TIMEOUT) -> None:
        """Queues nothing more and gives the queued notices at most bound seconds to be delivered: past it, or on a
        cancellation, the lane starts no callback any more (one already running is not interrupted) and drops the
        rest, logged at debug with their count. Once it returns no callback starts: the stop is decided under the lock
        the thread takes before each callback, so a callback is either committed to before it (it counts as running) or
        never called."""
        with self._lock:
            self._closed = True
            done = self._done
            self._lock.notify_all()
        if done is None:
            return
        finished = False
        try:
            async with asyncio.timeout(bound):
                await done.wait()
            finished = True
        except TimeoutError:
            pass
        finally:
            if not finished:
                self._stop(bound)

    def _stop(self, bound: float) -> None:
        with self._lock:
            self._stopped = True
            left, running = len(self._queue), self._in_call
            self._queue.clear()
            self._lock.notify_all()
        log.debug(
            "Hub notice callbacks not done within the shutdown's wait of %s: %d hub notice(s) dropped "
            "(%d callback running, not interrupted)",
            duration_text(bound),
            left,
            1 if running else 0,
        )


__all__ = [
    "NOTICE_DRAIN_TIMEOUT",
    "Notice",
    "NoticeKey",
    "NoticeKind",
    "NoticeLane",
    "log_line",
    "notice_key",
    "notice_of",
]
