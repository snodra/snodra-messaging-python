"""Events from outside: a partner's answer, taken by the service's own endpoint, applied once by its delivery id.

The service exposes its own endpoint (a webhook), verifies the request (:func:`snodra.verify_webhook`), turns the body
into an event and calls :meth:`snodra.App.accept_external`. The event goes through the local dispatch: the ordinary
event handlers of this service, then its sagas, never the event store.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncIterator, Callable, Mapping
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from enum import Enum
from typing import Final

from snodra._codec import Codec
from snodra._events import EventHeaders
from snodra._messages import type_name, type_version
from snodra._saga_failure import LocalEventDispatcher, LocalOutcome
from snodra._store import ProcessedMarker, ProcessedStore
from snodra._versions import SkippedVersions

log = logging.getLogger(__name__)

INGRESS_MARKER_PREFIX: Final = "ingress:"
"""The prefix of the marker that remembers a finished delivery, ``ingress:<source>:<dedupeKey>``, next to the
processors' and the sagas' own markers in the processed events."""

RESERVED_SOURCE_NAMES: Final = frozenset({"processor", "saga", "ingress", "failed"})
"""The source names an event from outside cannot have: their markers would collide with the library's marker
families."""


class IngressResult(Enum):
    """What :meth:`snodra.App.accept_external` did with an event: both answers mean the partner may stop sending it."""

    ACCEPTED = "accepted"
    """The event was applied now, or nothing in this service takes it (no marker then)."""

    DUPLICATE = "duplicate"
    """An earlier call with the same source and dedupe key already returned: nothing was applied now."""


def check_source(source: object) -> str:
    """``source`` as an external source name; ``ValueError`` for a blank one or a reserved one."""
    if not isinstance(source, str) or not source.strip():
        raise ValueError("the source of an event from outside must not be blank")
    if source in RESERVED_SOURCE_NAMES:
        raise ValueError(
            f"source {source!r} is reserved (its markers would collide with the library's marker families "
            f"{sorted(RESERVED_SOURCE_NAMES)}): choose another name"
        )
    return source


@dataclass
class _KeyLock:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    users: int = 0


class ExternalEventIngress:
    """The ingress of one app; see :meth:`snodra.App.accept_external`."""

    def __init__(
        self,
        local: LocalEventDispatcher,
        markers: ProcessedStore,
        codec: Codec,
        *,
        clock: Callable[[], int],
    ) -> None:
        self._local = local
        self._markers = markers
        self._codec = codec
        self._clock = clock
        self._skipped = SkippedVersions()
        self._locks: dict[str, _KeyLock] = {}

    async def accept(
        self, source: str, dedupe_key: str, event: object, headers: Mapping[str, str] | None = None
    ) -> IngressResult:
        check_source(source)
        if not isinstance(dedupe_key, str) or not dedupe_key.strip():
            raise ValueError("the dedupe key of an event from outside must not be blank")
        if isinstance(event, type):
            raise TypeError(f"accept_external takes an event, not the class {event.__qualname__}")
        type_ = type_name(event)
        dedupe_id = f"{source}:{dedupe_key}"
        async with self._serialized(dedupe_id):
            return await self._accept(source, dedupe_key, dedupe_id, type_, event, headers or {})

    async def _accept(
        self,
        source: str,
        dedupe_key: str,
        dedupe_id: str,
        type_: str,
        event: object,
        given: Mapping[str, str],
    ) -> IngressResult:
        marker = INGRESS_MARKER_PREFIX + dedupe_id
        if await self._markers.exists(marker):
            return IngressResult.DUPLICATE
        version = type_version(event)
        correlation_id = given.get(EventHeaders.CORRELATION_ID)
        headers = {
            **given,
            EventHeaders.ID: dedupe_id,
            EventHeaders.TYPE: type_,
            EventHeaders.SOURCE: source,
            EventHeaders.SCHEMA_VERSION: str(version),
            EventHeaders.CORRELATION_ID: correlation_id if correlation_id and correlation_id.strip() else dedupe_id,
        }
        outcome = await self._local.dispatch(dedupe_id, type_, self._codec.encode(event), headers)
        if outcome is LocalOutcome.NO_INTEREST:
            log.warning(
                "the event %s of type %s from %s has no handler or saga in this service: accepted, nothing applied",
                dedupe_key,
                type_,
                source,
            )
            return IngressResult.ACCEPTED
        if outcome is LocalOutcome.SKIPPED:
            if self._skipped.due(source, type_, version, int(self._clock())):
                log.info(
                    "events of type %s from %s (version %d, first one %s) are another version of the type than this "
                    "service's handlers and sagas consume: skipped (logged once a minute per source, type and version)",
                    type_,
                    source,
                    version,
                    dedupe_key,
                )
            return IngressResult.ACCEPTED
        # False: the same delivery finished elsewhere first, and the dispatch above skipped everything by its markers.
        recorded = await self._markers.record(ProcessedMarker(marker, type_, int(self._clock())))
        return IngressResult.ACCEPTED if recorded else IngressResult.DUPLICATE

    @asynccontextmanager
    async def _serialized(self, dedupe_id: str) -> AsyncIterator[None]:
        """One delivery of a dedupe id at a time in this instance: a simultaneous one waits, then finds its marker."""
        entry = self._locks.get(dedupe_id)
        if entry is None:
            entry = self._locks[dedupe_id] = _KeyLock()
        entry.users += 1
        try:
            async with entry.lock:
                yield
        finally:
            entry.users -= 1
            if entry.users == 0:
                del self._locks[dedupe_id]


__all__ = [
    "INGRESS_MARKER_PREFIX",
    "RESERVED_SOURCE_NAMES",
    "ExternalEventIngress",
    "IngressResult",
    "check_source",
]
