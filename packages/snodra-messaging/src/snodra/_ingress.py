"""Events from outside: a partner's answer, taken by the service's own endpoint, applied once by its delivery id.

The service exposes its own endpoint (a webhook), verifies the request (:func:`snodra.verify_webhook`), turns the body
into an event and calls :meth:`snodra.App.accept_external`. The event goes through the local dispatch: the ordinary
event handlers of this service, then its sagas, never the event store.
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Mapping
from enum import Enum
from typing import Final

from snodra._codec import Codec
from snodra._events import EventHeaders
from snodra._identity import AUTHORIZATION
from snodra._local_dispatch import LocalEventDispatcher, LocalOutcome
from snodra._messages import type_name, type_version
from snodra._store import ProcessedMarker, ProcessedStore
from snodra._versions import SkippedVersions

log = logging.getLogger(__name__)

INGRESS_MARKER_PREFIX: Final = "ingress:"
"""The prefix of the marker that remembers a finished delivery, ``ingress:<source>:<dedupeKey>``, next to the
processors' and the sagas' own markers in the processed events."""

RESERVED_SOURCE_NAMES: Final = frozenset({"processor", "saga", "ingress", "failed"})
"""The source names an event from outside cannot have: their markers would collide with the library's marker
families."""

_IDENTITY_HEADERS: Final = frozenset({AUTHORIZATION.lower(), EventHeaders.USER_ID.lower()})
"""The headers that would give an event from outside a caller or a user (in lower case): dropped from what the handlers
see, so nothing downstream acts as a user, forwards a token, or publishes a user id for it."""


class IngressResult(Enum):
    """What :meth:`snodra.App.accept_external` did with an event: both answers mean the partner may stop sending it."""

    ACCEPTED = "accepted"
    """The event was applied now, or nothing in this service takes it (no marker then)."""

    DUPLICATE = "duplicate"
    """An earlier call with the same source and dedupe key already returned: nothing was applied now."""


def check_source(source: object) -> str:
    """``source`` as an external source name; ``ValueError`` for a blank one or one whose first ``:``-separated
    part is reserved (a marker family: ``processor``, ``saga``, ``ingress`` or ``failed``)."""
    if not isinstance(source, str) or not source.strip():
        raise ValueError("the source of an event from outside must not be blank")
    family = source.split(":", 1)[0]
    if family in RESERVED_SOURCE_NAMES:
        raise ValueError(
            f"source {source!r} is reserved (its first ':'-separated part {family!r} would collide with the library's "
            f"marker families {sorted(RESERVED_SOURCE_NAMES)}): choose another name"
        )
    return source


def external_headers(
    given: Mapping[str, str], *, dedupe_id: str, type_: str, source: str, version: int
) -> dict[str, str]:
    """What the handlers of an event from outside read as its headers (a webhook's or a partner record's).

    ``given`` without the identity headers (``authorization`` and ``userId`` in any letter case), with ``id`` (the
    dedupe id), ``type``, ``source`` (the source's name) and ``snodra-schema-version`` (the version of the class the
    event is) set over it, and ``correlationId``: the given one when it is not blank, else the dedupe id.
    """
    correlation_id = given.get(EventHeaders.CORRELATION_ID)
    return {
        **{name: value for name, value in given.items() if name.lower() not in _IDENTITY_HEADERS},
        EventHeaders.ID: dedupe_id,
        EventHeaders.TYPE: type_,
        EventHeaders.SOURCE: source,
        EventHeaders.SCHEMA_VERSION: str(version),
        EventHeaders.CORRELATION_ID: correlation_id if correlation_id and correlation_id.strip() else dedupe_id,
    }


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

    async def accept(
        self, source: str, dedupe_key: str, event: object, headers: Mapping[str, str] | None = None
    ) -> IngressResult:
        check_source(source)
        if not isinstance(dedupe_key, str) or not dedupe_key.strip():
            raise ValueError("the dedupe key of an event from outside must not be blank")
        if isinstance(event, type):
            raise TypeError(f"accept_external takes an event, not the class {event.__qualname__}")
        type_ = type_name(event)
        return await self._accept(source, dedupe_key, f"{source}:{dedupe_key}", type_, event, headers or {})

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
        headers = external_headers(given, dedupe_id=dedupe_id, type_=type_, source=source, version=version)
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
        # False: a simultaneous delivery of the same id finished first, and the dispatch above skipped everything by
        # its markers.
        recorded = await self._markers.record(ProcessedMarker(marker, type_, int(self._clock())))
        return IngressResult.ACCEPTED if recorded else IngressResult.DUPLICATE


__all__ = [
    "INGRESS_MARKER_PREFIX",
    "RESERVED_SOURCE_NAMES",
    "ExternalEventIngress",
    "IngressResult",
    "check_source",
    "external_headers",
]
