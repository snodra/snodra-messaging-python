"""The local dispatch: one event run inside this service, without the event store.

The ordinary event handlers of every processor that has one for the event's type, then the sagas. It serves the saga
failure notice and the events that come from outside (:meth:`snodra.App.accept_external`).
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable, Mapping
from enum import Enum

from snodra._codec import Codec
from snodra._context import MessageInfo
from snodra._events import EventRegistry, event_handling, event_message, processor_marker
from snodra._saga_runtime import SagaRuntime
from snodra._store import MessageStore, ProcessedMarker
from snodra._versions import header_version, malformed

log = logging.getLogger(__name__)


class LocalOutcome(Enum):
    """What :meth:`LocalEventDispatcher.dispatch` did with an event."""

    HANDLED = "handled"
    """An ordinary handler ran now, or the saga stage ran."""

    DUPLICATE = "duplicate"
    """The ordinary handlers had already run for this id and no saga is interested: nothing was done."""

    NO_INTEREST = "no_interest"
    """No ordinary handler and no saga wants the type: nothing was done and no marker written."""

    UNCLAIMED = "unclaimed"
    """No ordinary handler, and the saga stage is interested in the type but applied the event to no saga instance."""

    SKIPPED = "skipped"
    """The event names another version of its type than every interested handler and saga consumes: nothing was done
    and no marker written."""


class _Duplicate(Exception):
    """Raised inside a stage-1 transaction when its marker exists: rolls the transaction back and skips the stage."""


class LocalEventDispatcher:
    """Runs one event inside this service, without the event store: first the ordinary handlers of **every** processor
    that has one for its type (stage 1; ``default`` first, then by name), then the sagas (stage 2).

    Each processor's stage 1 runs in one transaction of the message store with its marker
    ``processor:<processor>:<eventId>`` (no processor, source, segment or position on it: it was not delivered from an
    event-store position, so no reset range deletes it); an existing marker skips the processor and a handler failure
    rolls its marker back. **Stage 2 runs even when stage 1 failed**: the first failure is held while the other
    processors and the sagas run, and raised afterwards (the later failures noted on it), so a retry applies nothing
    twice: the markers decide.

    **Versions.** The event names the version of its type in ``snodra-schema-version`` (absent reads as 1). A processor
    whose handlers consume another version, and the sagas when they consume another one, are left out; when that leaves
    nothing, the outcome is :attr:`LocalOutcome.SKIPPED`.
    """

    def __init__(
        self,
        *,
        store: MessageStore,
        registry: EventRegistry,
        codec: Codec,
        sagas: SagaRuntime | None,
        clock: Callable[[], int],
    ) -> None:
        self._store = store
        self._registry = registry
        self._codec = codec
        self._sagas = sagas
        self._clock = clock

    async def dispatch(self, event_id: str, type_: str, payload: bytes, headers: Mapping[str, str]) -> LocalOutcome:
        """Dispatches the event ``event_id`` of ``type_`` with its JSON ``payload``; ``headers`` are what the handlers
        read (:func:`snodra.current_message`). Raises the first failure after everything ran, and ``ValueError`` for a
        malformed version header before anything runs."""
        version = header_version(headers)
        if version is None:
            raise ValueError(f"the event {event_id}: {malformed(headers)}")
        wanting = [p for p in self._registry.processors() if self._registry.handlers(p, type_)]
        processors = [p for p in wanting if (self._registry.version(p, type_) or 1) == version]
        stage = self._sagas
        saga_interested = stage is not None and stage.interested(type_)
        saga_version = stage.event_version(type_) if stage is not None and saga_interested else None
        saga = saga_interested and (version if saga_version is None else saga_version) == version
        if not processors and not saga:
            return LocalOutcome.SKIPPED if wanting or saga_interested else LocalOutcome.NO_INTEREST
        info = event_message(event_id, type_, headers)
        handled = False
        failure: Exception | None = None
        for processor in processors:
            try:
                if await self._stage_one(processor, event_id, type_, payload, info):
                    handled = True
            except asyncio.CancelledError:
                raise
            except Exception as error:
                # Held until the other processors and the sagas ran: one failing handler group hides the event from
                # none of them.
                if failure is None:
                    failure = error
                else:
                    failure.add_note(f"processor {processor} failed too: {type(error).__name__}: {error}")
        applied = False
        if saga and stage is not None:
            try:
                applied = await stage.process(type_, bytes(payload), headers, event_id)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if failure is None:
                    raise
                failure.add_note(f"the saga stage failed too: {type(error).__name__}: {error}")
        if failure is not None:
            raise failure
        if processors and not handled and not saga:
            return LocalOutcome.DUPLICATE
        if not processors and not applied:
            return LocalOutcome.UNCLAIMED
        return LocalOutcome.HANDLED

    async def _stage_one(self, processor: str, event_id: str, type_: str, payload: bytes, info: MessageInfo) -> bool:
        """One processor's stage 1 in one transaction; true when its handlers ran, false for an existing marker."""
        marker = ProcessedMarker(
            id=processor_marker(processor, event_id), type_name=type_, processed_at_ms=int(self._clock())
        )
        try:
            async with self._store.transaction():
                if not await self._store.processed.record(marker):
                    # The port contract: a duplicate aborts the caller's transaction.
                    raise _Duplicate
                with event_handling(info, ""):
                    for handler in self._registry.handlers(processor, type_):
                        await handler.run(self._codec.decode(payload, handler.message))
        except _Duplicate:
            log.debug("event %s of type %s already processed in processor %s, skipping", event_id, type_, processor)
            return False
        return True


__all__ = ["LocalEventDispatcher", "LocalOutcome"]
