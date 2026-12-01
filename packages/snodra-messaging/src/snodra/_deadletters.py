"""The dead letters of the processors (mode ``collection``): list, retry, retry all and discard, from code
(:attr:`snodra.App.dead_letters`) and from the hub's control actions, which run the same code.

A record that exhausts its attempts is parked in the message store (``DeadLetterStore``) at
``<processor>:<source>:<segment>:<position>`` with the reason ``HANDLER_FAILED``; a record whose key has a parked letter
waits behind it as ``SEQUENCED`` (so the key's order holds), and a record that cannot be handled at all (no type header,
a payload that is not a JSON object) is parked ``INVALID``, which blocks nothing and is never retried. This module is
the admin side the control plane calls; the consumer parks (``snodra._consumer``).

A retry runs the processor's stage 1 once, under its stage-1 marker, and deletes the letter **in the same transaction**:
the handler's effects, the marker and the deletion commit together or not at all. A duplicate marker deletes the letter
and reports ``Duplicate``; a failure keeps the letter, counts the attempt and records the new error. Stage 2 (the sagas)
is not run again: it ran when the record was consumed.

On one instance, the retries and discards of one letter take turns (:class:`ItemLocks`): a local call waits for its
turn, the hub's action waits at most :data:`HUB_LOCK_WAIT` and is then refused ``LOCKED``. Across instances the
store's transaction is the guard: the marker and the letter's deletion commit together, once.

See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Processor control", Dead letters) and
https://snodra.damoreira.com/docs/server/processor-control/.
"""

from __future__ import annotations

import asyncio
import builtins
import contextvars
import logging
from collections.abc import AsyncIterator, Awaitable, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any

from snodra._codec import Codec
from snodra._errors import DeadLettersNotKept, NotRunHere
from snodra._events import EventRegistry, event_handling, event_message, processor_marker
from snodra._eventstore import EventHeaders, ProcessedMarker
from snodra._status import clean_text
from snodra._store import (
    DeadLetter,
    DeadLetterError,
    DeadLetterReason,
    DeadLetterSummary,
    MessageStore,
    bind_transaction,
)
from snodra._versions import SkippedVersions, header_version, malformed

log = logging.getLogger(__name__)

COLLECTION: str = "collection"
EVENT_STORE: str = "event-store"
LOG: str = "log"

MAX_LIST: int = 100
"""The most letters a ``DeadLetterList`` may ask for (the hub clamps to this too)."""

DEFAULT_LIMIT: int = 100
"""How many letters :meth:`DeadLetters.list` answers when no limit is given."""

STORE_BOUND: float = 5.0
"""The bound of one administration store call outside a retry's transaction, in seconds."""

HUB_LOCK_WAIT: float = 2.0
"""How long the hub's action on a letter waits for a local call on it, in seconds, before it is refused ``LOCKED``."""


@dataclass(frozen=True, slots=True)
class RetryOutcome:
    """What :meth:`DeadLetters.retry` did, by ``result``:

    - ``Retried``: the handlers ran and committed together with the letter's deletion;
    - ``Duplicate``: the processor's marker existed (the record was handled): the letter was deleted;
    - ``Failed``: the handlers failed again; the letter stays with ``attempts + 1``, the new error (``detail``), its
      last attempt and reason ``HANDLER_FAILED``;
    - ``Blocked``: an earlier letter of its key is parked (its id is ``detail``): retry or discard that one first.
      Nothing changed;
    - ``Skipped``: the letter names another version of its type than its processor consumes, so it was deleted
      without running a handler (``detail`` names both versions);
    - ``NotRetriable``: an ``INVALID`` letter, which can only be discarded;
    - ``NotFound``: no such letter (never parked, retried, discarded or expired).

    A call that fails raises; it never returns an outcome."""

    result: str
    detail: str = ""


@dataclass(frozen=True, slots=True)
class RetryAllOutcome:
    """What :meth:`DeadLetters.retry_all` did: letters retried (duplicates included), failed, blocked behind a failure,
    skipped (``INVALID``, gone, or of another version than its processor consumes)."""

    retried: int
    failed: int
    blocked: int
    skipped: int


def _order(summary: DeadLetterSummary) -> tuple[int, str]:
    """The retry-all order of a letter's group: the earlier parked, then the id."""
    return (summary.parked_at_ms, summary.id)


class _Duplicate(Exception):
    """Raised inside the retry's transaction so a duplicate marker aborts it (the port's contract: the caller rolls
    back when ``record`` answers false)."""


class _Gone(Exception):
    """The letter was deleted (retried or discarded elsewhere) before its retry's transaction could delete it: nothing
    of the handling commits."""


class Busy(Exception):
    """The hub's action waited :data:`HUB_LOCK_WAIT` for a letter that a local call on this instance holds."""


class _Held(Exception):
    """:meth:`ItemLocks.hold` gave up waiting."""


class ItemLocks:
    """One lock per item (a dead letter's or a parked saga event's id), in this process: the retries and discards of
    one item take turns. Not re-entrant: a handler must not retry or discard the letter or parked event it runs for."""

    def __init__(self) -> None:
        self._locks: dict[str, tuple[asyncio.Lock, int]] = {}

    @asynccontextmanager
    async def hold(self, item: str, wait: float | None) -> AsyncIterator[None]:
        """Holds ``item``'s lock; waits for it until cancelled (``wait`` None), or at most ``wait`` seconds and then
        raises :class:`_Held`."""
        lock, users = self._locks.get(item, (asyncio.Lock(), 0))
        self._locks[item] = (lock, users + 1)
        try:
            if wait is None:
                await lock.acquire()
            else:
                try:
                    async with asyncio.timeout(wait):
                        await lock.acquire()
                except TimeoutError:
                    raise _Held from None
            try:
                yield
            finally:
                lock.release()
        finally:
            lock, users = self._locks[item]
            if users <= 1:
                del self._locks[item]
            else:
                self._locks[item] = (lock, users - 1)


class AdminCalls:
    """The administration calls of one app in flight. Each runs as a task of its own, outside any transaction of the
    caller, that the app's shutdown cancels (its transaction rolls back and nothing is recorded); a call is refused
    before :meth:`snodra.App.start` and after the shutdown."""

    def __init__(self) -> None:
        self._tasks: set[asyncio.Task[Any]] = set()
        self._open = False
        self._closed = False

    def open(self) -> None:
        """The app started: calls run."""
        self._open = True

    def refuse(self) -> None:
        """The app's shutdown began: no new call runs (the calls in flight go on until :meth:`close`)."""
        self._closed = True

    def close(self) -> list[asyncio.Task[Any]]:
        """The app shuts down: no new call runs; the calls in flight, for the shutdown to cancel and await."""
        self._closed = True
        return list(self._tasks)

    def check(self, what: str) -> None:
        """Refuses a call before the start and after the shutdown."""
        if self._closed:
            raise RuntimeError(f"{what}: the app was shut down")
        if not self._open:
            raise RuntimeError(f"{what} needs a started app: call it after App.start")

    async def run[T](self, what: str, call: Callable[[], Coroutine[Any, Any, T]]) -> T:
        """Runs ``call()`` as its own task; a cancellation of the caller cancels it, and one by the shutdown raises
        ``RuntimeError``."""
        self.check(what)
        context = contextvars.copy_context()
        context.run(bind_transaction, None)  # the call's transactions are its own, never the caller's
        task = asyncio.create_task(call(), name=f"snodra:admin:{what}", context=context)
        self._tasks.add(task)
        task.add_done_callback(self._tasks.discard)
        try:
            return await task
        except asyncio.CancelledError:
            current = asyncio.current_task()
            if task.cancelled() and (current is None or not current.cancelling()):
                raise RuntimeError(f"{what}: the app shut down meanwhile; nothing of it was recorded") from None
            raise


async def bounded[T](call: Awaitable[T], seconds: float = STORE_BOUND) -> T:
    """``call``, refused with ``TimeoutError`` after ``seconds``: an administration store call outside a transaction."""
    async with asyncio.timeout(seconds):
        return await call


class DeadLetters:
    """The dead letters of the processors this instance runs: the administration of mode ``collection``, which a
    service exposes on its own admin endpoints (:attr:`snodra.App.dead_letters`). The hub's control actions run the same
    code.

    Every call needs a started app and raises :class:`~snodra.DeadLettersNotKept` first when the app keeps no letters
    (``dead_letter_mode`` not ``collection``, or no message store). A call that names a processor this instance does not
    run, or a letter of one, raises :class:`~snodra.NotRunHere` (a ``ValueError``) and changes nothing; :meth:`list` and
    :meth:`count` without a processor read every processor's letters. A store call outside a retry's transaction is
    bounded at :data:`STORE_BOUND` seconds (``TimeoutError``).

    A retry runs the letter's processor's handlers for its type once, under the record's marker, and deletes the letter
    in the same transaction: see :class:`RetryOutcome`. The retries and discards of one letter on this instance take
    turns, a local call waiting until it is cancelled; the wait is not re-entrant, so a handler must not retry or
    discard its own letter. A cancelled call, or one ended by the app's shutdown, rolls its transaction back and records
    no failure.
    """

    def __init__(
        self,
        mode: str,
        store: MessageStore | None,
        registry: EventRegistry,
        codec: Codec,
        processors: set[str] | None,
        clock: Callable[[], int],
        *,
        calls: AdminCalls | None = None,
        locks: ItemLocks | None = None,
    ) -> None:
        self._mode = mode
        self._store = store
        self._registry = registry
        self._codec = codec
        self._processors: frozenset[str] = frozenset(processors or ())
        self._clock = clock
        self._calls = calls
        self._locks = ItemLocks() if locks is None else locks
        self._hub_wait = HUB_LOCK_WAIT
        self._skipped_versions = SkippedVersions()
        self._skipped = 0

    def attach(self, processors: set[str] | tuple[str, ...]) -> None:
        """The processors this instance runs, known once the app started."""
        self._processors = frozenset(processors)

    @property
    def skipped_versions(self) -> int:
        """The letters a retry deleted unhandled because they name another version of their type."""
        return self._skipped

    @property
    def mode(self) -> str:
        """Where an exhausted record goes: ``collection``, ``event-store`` or ``log``."""
        return self._mode

    def _available(self) -> MessageStore:
        if self._mode != COLLECTION:
            raise DeadLettersNotKept(
                f"dead letters are not kept in mode {self._mode} "
                "(dead_letter_mode, SNODRA_EVENTS_DEAD_LETTER_MODE): there is nothing to list, retry or discard"
            )
        if self._store is None:
            raise DeadLettersNotKept(
                "dead letters are kept in the message store, and the app has none (store=): there is nothing to list, "
                "retry or discard"
            )
        return self._store

    def _require_runs(self, processor: str) -> None:
        if processor not in self._processors:
            raise NotRunHere(f"processor {processor} does not run on this instance: use an instance that runs it")

    def _check(self, what: str) -> None:
        """Refuses a call before the app started and once its shutdown began (after the mode and store checks)."""
        if self._calls is not None:
            self._calls.check(what)

    async def _call[T](self, what: str, call: Callable[[], Coroutine[Any, Any, T]]) -> T:
        if self._calls is None:
            return await call()
        return await self._calls.run(what, call)

    # ---- the local administration ----------------------------------------------------------------

    async def list(self, processor: str | None = None, limit: int = DEFAULT_LIMIT) -> builtins.list[DeadLetter]:
        """The letters of ``processor`` (every processor's when ``None``), oldest ``parked_at_ms`` first, then by id,
        at most ``limit`` (at least 1)."""
        store = self._available()
        self._check("DeadLetters.list")
        if limit < 1:
            raise ValueError(f"limit must be at least 1, was {limit}")
        if processor is not None:
            self._require_runs(processor)
        return await self._call("DeadLetters.list", lambda: bounded(store.dead_letters.list(processor, limit)))

    async def get(self, id: str) -> DeadLetter | None:
        """The letter ``id``, or ``None``; a letter of a processor that does not run here is refused."""
        store = self._available()
        self._check("DeadLetters.get")
        found = await self._call("DeadLetters.get", lambda: bounded(store.dead_letters.get(id)))
        if found is None:
            return None
        self._require_runs(found.processor)
        return found

    async def count(self, processor: str | None = None) -> int:
        """How many letters ``processor`` (every processor when ``None``) has, over all instances."""
        store = self._available()
        self._check("DeadLetters.count")
        if processor is not None:
            self._require_runs(processor)
        return await self._call("DeadLetters.count", lambda: bounded(store.dead_letters.count(processor)))

    async def retry(self, id: str) -> RetryOutcome:
        """Retries the letter ``id`` once; see :class:`RetryOutcome`."""
        store = self._available()
        self._check("DeadLetters.retry")
        return await self._call("DeadLetters.retry", lambda: self._retry_one(store, id, None, None))

    async def retry_all(self, processor: str) -> RetryAllOutcome:
        """Retries every letter of ``processor``: per key in position order, keys by their head's ``parked_at_ms`` then
        id, a key stopping at its first failure or block (its later letters count as blocked); then the keyless
        letters by ``parked_at_ms`` then id. ``INVALID`` letters, letters gone meanwhile and letters of another version
        are skipped."""
        store = self._available()
        self._check("DeadLetters.retry_all")
        self._require_runs(processor)
        return await self._call("DeadLetters.retry_all", lambda: self._retry_all(store, processor, None))

    async def discard(self, id: str) -> bool:
        """Deletes the letter ``id`` without handling it; false when there was none. Discarding a key's head lets its
        next letter be retried."""
        store = self._available()
        self._check("DeadLetters.discard")
        return await self._call("DeadLetters.discard", lambda: self._discard_one(store, id, None, None))

    # ---- the hub's control actions -----------------------------------------------------------------

    async def _hub_list(self, processor: str, limit: int) -> builtins.list[DeadLetter]:
        store = self._available()
        self._require_runs(processor)
        return await bounded(store.dead_letters.list(processor, limit))

    async def _hub_count(self, processor: str) -> int:
        store = self._available()
        self._require_runs(processor)
        return await bounded(store.dead_letters.count(processor))

    async def _hub_retry(self, processor: str, id: str) -> RetryOutcome:
        """A retry of the hub: a letter of another processor is ``NotFound``; :class:`Busy` when a local call holds the
        letter for longer than the hub's wait."""
        return await self._retry_one(self._available(), id, processor, self._hub_wait)

    async def _hub_retry_all(self, processor: str) -> RetryAllOutcome:
        store = self._available()
        self._require_runs(processor)
        return await self._retry_all(store, processor, self._hub_wait)

    async def _hub_discard(self, processor: str, id: str) -> bool:
        return await self._discard_one(self._available(), id, processor, self._hub_wait)

    # ---- one letter at a time ------------------------------------------------------------------------

    async def _retry_one(self, store: MessageStore, id: str, processor: str | None, wait: float | None) -> RetryOutcome:
        """Retries ``id`` holding its lock; ``processor`` given (the hub's), a letter of another one is ``NotFound``."""
        try:
            async with self._locks.hold(id, wait):
                found = await bounded(store.dead_letters.get(id))
                if found is None or (processor is not None and found.processor != processor):
                    return RetryOutcome("NotFound")
                self._require_runs(found.processor)
                return await self._retry(store, found)
        except _Held:
            raise Busy(f"dead letter {id} is being retried on this instance; try again") from None

    async def _discard_one(self, store: MessageStore, id: str, processor: str | None, wait: float | None) -> bool:
        try:
            async with self._locks.hold(id, wait):
                found = await bounded(store.dead_letters.get(id))
                if found is None or (processor is not None and found.processor != processor):
                    return False
                self._require_runs(found.processor)
                deleted = await bounded(store.dead_letters.delete(id))
        except _Held:
            raise Busy(f"dead letter {id} is being retried on this instance; try again") from None
        if deleted:
            log.info("Discarded dead letter %s (%s of type %s)", id, found.reason, found.event_type)
        return deleted

    async def _retry_all(self, store: MessageStore, processor: str, wait: float | None) -> RetryAllOutcome:
        """``wait`` given (the hub's), it bounds the waits for letters held here all together, not each one."""
        loop = asyncio.get_running_loop()
        deadline = None if wait is None else loop.time() + wait
        summaries = await bounded(store.dead_letters.summaries(processor))
        retried = failed = blocked = 0
        skipped = sum(1 for summary in summaries if summary.reason is DeadLetterReason.INVALID)
        retriable = [summary for summary in summaries if summary.reason is not DeadLetterReason.INVALID]
        groups: builtins.list[builtins.list[DeadLetterSummary]] = []
        by_key: dict[str, builtins.list[DeadLetterSummary]] = {}
        for summary in retriable:
            if summary.key is not None:
                by_key.setdefault(summary.key, []).append(summary)
        groups.extend(sorted(by_key.values(), key=lambda group: _order(group[0])))
        groups.extend([summary] for summary in sorted((s for s in retriable if s.key is None), key=_order))
        for group in groups:
            stopped = False
            for summary in group:
                if stopped:
                    blocked += 1
                    continue
                left = None if deadline is None else max(0.0, deadline - loop.time())
                try:
                    outcome = await self._retry_one(store, summary.id, processor, left)
                except Busy:
                    raise Busy(
                        f"dead letter {summary.id} of processor {processor} is being retried on this instance; try "
                        f"again ({retried} retried, {failed} failed, {blocked} blocked, {skipped} skipped before it)"
                    ) from None
                if outcome.result in ("Retried", "Duplicate"):
                    retried += 1
                elif outcome.result == "Failed":
                    failed += 1
                    stopped = True
                elif outcome.result == "Blocked":
                    blocked += 1
                    stopped = True
                else:  # NotRetriable, NotFound (gone meanwhile), Skipped
                    skipped += 1
        log.info(
            "Retried the dead letters of processor %s: %d retried, %d failed, %d blocked, %d skipped",
            processor,
            retried,
            failed,
            blocked,
            skipped,
        )
        return RetryAllOutcome(retried, failed, blocked, skipped)

    async def _retry(self, store: MessageStore, letter: DeadLetter) -> RetryOutcome:
        if letter.reason is DeadLetterReason.INVALID:
            return RetryOutcome("NotRetriable")
        if letter.key is not None:
            earlier = await bounded(store.dead_letters.earlier(letter.processor, letter.key, letter.position))
            if earlier is not None:
                return RetryOutcome("Blocked", earlier)
        type_name = letter.event_type
        if type_name is None or not type_name.strip():
            return RetryOutcome("NotRetriable")  # only INVALID letters carry no type
        handlers = self._registry.handlers(letter.processor, type_name)
        dedupe_id = letter.dedupe_id()
        # The consumer's version rule: a letter of another version than the one the processor consumes is skipped, here
        # by deleting it without running a handler.
        version = header_version(letter.headers)
        if version is None:
            return RetryOutcome("NotRetriable", malformed(letter.headers))
        registered = self._registry.version(letter.processor, type_name)
        if registered is not None and registered != version:
            if not await bounded(store.dead_letters.delete(letter.id)):
                return RetryOutcome("NotFound")
            self._skipped += 1
            if self._skipped_versions.first(letter.processor, type_name, version):
                log.info(
                    "Processor %s skips the records of event type %s that are version %d: it consumes version %d",
                    letter.processor,
                    type_name,
                    version,
                    registered,
                )
            log.info(
                "Dead letter %s of type %s is version %d, processor %s consumes version %d: deleted it without running "
                "the handlers",
                letter.id,
                type_name,
                version,
                letter.processor,
                registered,
            )
            return RetryOutcome("Skipped", f"letter is version {version}, the processor consumes version {registered}")
        if not handlers:
            error = DeadLetterError.new("NoHandler", f"no handler for {type_name} in processor {letter.processor}")
            return await self._failed(store, letter, error)
        # A letter parked while its processor replayed is retried as a replay: the handlers marked for no replay are
        # skipped (the marker is still written, so the letter is deleted with it).
        active = tuple(handler for handler in handlers if not letter.replay or handler.replay)
        info = event_message(dedupe_id, type_name, letter.headers)
        user_id = letter.headers.get(EventHeaders.USER_ID, "")
        marker = ProcessedMarker(
            id=processor_marker(letter.processor, dedupe_id),
            type_name=type_name,
            processed_at_ms=self._clock(),
            processor=letter.processor,
            source=letter.source,
            segment=letter.segment,
            position=letter.position,
        )
        try:
            with event_handling(info, user_id):
                async with store.transaction():
                    if not await store.processed.record(marker):
                        raise _Duplicate
                    for handler in active:
                        message: object = self._codec.decode(letter.payload, handler.message)
                        await handler.run(message)
                    if not await store.dead_letters.delete_in(letter.id):
                        raise _Gone
        except _Duplicate:
            await bounded(store.dead_letters.delete(letter.id))
            log.info("Dead letter %s was already handled; deleted it", letter.id)
            return RetryOutcome("Duplicate")
        except _Gone:
            return RetryOutcome("NotFound")
        except asyncio.CancelledError:
            raise
        except Exception as error:
            letter_error = DeadLetterError.new(type(error).__name__, clean_text(str(error)))
            return await self._failed(store, letter, letter_error)
        log.info("Retried dead letter %s", letter.id)
        return RetryOutcome("Retried")

    async def _failed(self, store: MessageStore, letter: DeadLetter, error: DeadLetterError) -> RetryOutcome:
        if not await bounded(store.dead_letters.record_failure(letter.id, error, self._clock())):
            return RetryOutcome("NotFound")
        log.warning("Retry of dead letter %s failed: %s: %s", letter.id, error.type_name, error.message)
        return RetryOutcome("Failed", error.message)
