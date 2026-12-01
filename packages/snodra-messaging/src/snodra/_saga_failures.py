"""The parked saga events (``saga_failures``) from code: list, retry, retry all and discard.

An event whose saga handler failed all its attempts waits in the message store's ``saga_failures`` until the cause is
fixed, then it is retried (re-delivered to the saga type that failed and applied once) or discarded. A retry runs the
type's handlers again with the attempts of a delivery; it ignores the type's marker (parking left it by design) and
deletes the failure in the transaction that applies the event, so concurrent retries, on one instance or several,
apply it once. A failure that fails again stays, with its attempts increased and the new error. A discarded event keeps
its marker: redelivering the record does not apply it either.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-4-sagas.
"""

from __future__ import annotations

import builtins
import logging
from collections.abc import Callable, Coroutine
from typing import Any

from snodra._deadletters import AdminCalls, ItemLocks, bounded
from snodra._errors import ConfigurationError, NotRunHere
from snodra._saga_runtime import SagaRuntime
from snodra._store import MessageStore, SagaFailureDocument

log = logging.getLogger(__name__)


def _lock(failure_id: str) -> str:
    return f"saga-failure:{failure_id}"


class SagaFailures:
    """The parked saga events, which a service exposes on its own admin endpoints (:attr:`snodra.App.saga_failures`).

    Every call needs a started app with a message store (:class:`~snodra.ConfigurationError` without one, the
    library's usual answer for a missing store; the dead letters answer :class:`~snodra.DeadLettersNotKept` there
    instead, their one error for every call with no letters to work on). A retry of a parked event whose saga type this
    instance does not run raises :class:`~snodra.NotRunHere` (a ``ValueError``) and writes nothing: the event keeps its
    error. A store call outside a retry's transaction is bounded at 5 seconds
    (``TimeoutError``).

    The retries and discards of one parked event on this instance take turns, each waiting until it is cancelled; the
    wait is not re-entrant, so a saga handler must not retry or discard the event it handles. A cancelled retry, or one
    ended by the app's shutdown, rolls its transaction back and records nothing.
    """

    def __init__(self, store: MessageStore | None, *, calls: AdminCalls, locks: ItemLocks) -> None:
        self._store = store
        self._calls = calls
        self._locks = locks
        self._runtime: SagaRuntime | None = None

    def attach(self, runtime: SagaRuntime | None) -> None:
        """The saga runtime of the started app (none when it has no saga)."""
        self._runtime = runtime

    def _available(self) -> MessageStore:
        if self._store is None:
            raise ConfigurationError(
                "the parked saga events are kept in the message store, and the app has none: pass store= to App"
            )
        return self._store

    async def _call[T](self, what: str, call: Callable[[], Coroutine[Any, Any, T]]) -> T:
        self._calls.check(what)
        return await self._calls.run(what, call)

    async def list(self, type_: str | None = None) -> builtins.list[SagaFailureDocument]:
        """The parked events of saga type ``type_`` (every type when ``None``), the longest waiting first."""
        store = self._available()
        return await self._call("SagaFailures.list", lambda: bounded(store.sagas.failures.list(type_)))

    async def retry(self, id: str) -> bool:
        """Re-delivers the parked event ``id`` (``<sagaType>:<eventId>``) to its saga type. True when it was applied, or
        matched no instance (the failure is deleted); false when it is unknown (never parked, retried or discarded) or
        failed again (it stays, with its attempts increased and the new error)."""
        store = self._available()
        return await self._call("SagaFailures.retry", lambda: self._retry_one(store, id))

    async def retry_all(self, type_: str) -> int:
        """Retries every parked event of saga type ``type_``, the longest waiting first; how many were applied. A type
        this instance does not run is refused when it has parked events, and none is touched."""
        store = self._available()
        return await self._call("SagaFailures.retry_all", lambda: self._retry_all(store, type_))

    async def discard(self, id: str) -> bool:
        """Drops the parked event ``id`` without applying it; false when unknown."""
        store = self._available()
        return await self._call("SagaFailures.discard", lambda: self._discard_one(store, id))

    async def _retry_one(self, store: MessageStore, failure_id: str) -> bool:
        async with self._locks.hold(_lock(failure_id), None):
            failure = await bounded(store.sagas.failures.find(failure_id))
            if failure is None:
                return False
            runtime = self._runtime
            if runtime is None or not runtime.runs(failure.saga_type):
                raise NotRunHere(
                    f"saga type {failure.saga_type} does not run on this instance: parked event {failure.id} is left "
                    "as it was"
                )
            applied = await runtime.reapply(failure)
        if applied:
            log.info("Retried parked saga event %s", failure_id)
        return applied

    async def _retry_all(self, store: MessageStore, saga_type: str) -> int:
        parked = await bounded(store.sagas.failures.list(saga_type))
        if not parked:
            return 0
        if self._runtime is None or not self._runtime.runs(saga_type):
            raise NotRunHere(
                f"saga type {saga_type} does not run on this instance: its parked events ({len(parked)}) are left as "
                "they were"
            )
        applied = 0
        for failure in parked:
            if await self._retry_one(store, failure.id):
                applied += 1
        log.info("Retried the parked events of saga type %s: %d of %d applied", saga_type, applied, len(parked))
        return applied

    async def _discard_one(self, store: MessageStore, failure_id: str) -> bool:
        async with self._locks.hold(_lock(failure_id), None):
            deleted = await bounded(store.sagas.failures.delete(failure_id))
        if deleted:
            log.info("Discarded parked saga event %s", failure_id)
        return deleted


__all__ = ["SagaFailures"]
