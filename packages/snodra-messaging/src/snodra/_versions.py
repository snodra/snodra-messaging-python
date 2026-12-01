"""The schema version headers: what names them, how a value is written and read, and what a request carries.

``snodra-schema-version`` is the version of a request type or of an event type, ``snodra-response-schema-version`` the
version of the response the caller expects. Every request carries both and every event carries the first, always
explicit (also for version 1). One parser reads them everywhere: requests, events and the entries a saga stored.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (Request headers, Event versions).
"""

from __future__ import annotations

import logging
import re
import types
import typing
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any, Final

from snodra._messages import MAX_VERSION, declared_name, type_version

PAYLOAD_HEADER: Final = "snodra-schema-version"
"""The version of the payload: of the request type, or of the event type."""

RESPONSE_HEADER: Final = "snodra-response-schema-version"
"""The version of the response the caller expects."""

RESERVED_HEADERS: Final = frozenset({PAYLOAD_HEADER, RESPONSE_HEADER})
"""The names a call may not set, in lower case."""

_VERSION: Final = re.compile(r"[1-9][0-9]*", re.ASCII)


def parse_version(value: str) -> int | None:
    """The version ``value`` writes, or None when it is not one: ASCII digits without a sign, a leading zero or white
    space (``[1-9][0-9]*``) that fit an unsigned 32-bit integer."""
    if len(value) > 10 or _VERSION.fullmatch(value) is None:
        return None
    version = int(value)
    return version if version <= MAX_VERSION else None


def header_version(headers: Mapping[str, str], name: str = PAYLOAD_HEADER) -> int | None:
    """The version ``headers`` name under ``name``: 1 when the header is absent, None when it is malformed."""
    value = headers.get(name)
    return 1 if value is None else parse_version(value)


def malformed(headers: Mapping[str, str], name: str = PAYLOAD_HEADER) -> str:
    """Why the header ``name`` of ``headers`` is no version, for an error or a log line."""
    return f"{name} header {headers.get(name)!r} is not a version (a positive integer up to {MAX_VERSION})"


@dataclass(frozen=True, slots=True)
class RequestVersions:
    """The versions a request carries: the version of the request type and of the response it expects."""

    payload: int = 1
    response: int = 1

    def headers(self) -> dict[str, str]:
        """Both headers, explicit."""
        return {PAYLOAD_HEADER: str(self.payload), RESPONSE_HEADER: str(self.response)}


class MalformedRecordedVersion(ValueError):
    """A stored saga entry carries a version header that is present and no version: the entry is invalid."""


def recorded_version(headers: Mapping[str, str], name: str = PAYLOAD_HEADER) -> int:
    """The version a stored saga entry recorded under ``name``: 1 when the header is absent (an entry stored before
    versions were recorded), ``MalformedRecordedVersion`` when it is present and no version."""
    version = header_version(headers, name)
    if version is None:
        raise MalformedRecordedVersion(f"the stored entry's {malformed(headers, name)}")
    return version


def recorded_versions(headers: Mapping[str, str]) -> RequestVersions:
    """The versions a saga recorded with a command, read from the headers of its stored entry, each on its own: an
    absent one reads as version 1, whatever the other says; a malformed one raises ``MalformedRecordedVersion``."""
    return RequestVersions(recorded_version(headers, PAYLOAD_HEADER), recorded_version(headers, RESPONSE_HEADER))


def named_response(tp: Any) -> type | None:
    """The class with a ``message_type`` name that the response type ``tp`` is, or an optional of."""
    while isinstance(tp, typing.TypeAliasType):
        tp = tp.__value__
    if typing.get_origin(tp) in (typing.Union, types.UnionType):
        arms = [a for a in typing.get_args(tp) if a is not type(None)]
        return named_response(arms[0]) if len(arms) == 1 else None
    if isinstance(tp, type) and declared_name(tp) is not None:
        return tp
    return None


def response_version(response_tp: Any) -> int:
    """The version of the response a handler answers with ``response_tp`` (the reply of a command or query, the item of
    a stream, the initial result of a subscription), and so the one a caller expecting it sends: the version of a reply
    that has a ``message_type`` name (also as ``R | None`` or ``Optional[R]``), else 1 (``None``, a list, a plain
    dataclass). The contract a ``Register`` declares and the request header are both this, never two readings of it."""
    named = named_response(response_tp)
    return 1 if named is None else type_version(named)


MAX_SKIPPED_VERSIONS: Final = 1024
"""How many (scope, type, version) a :class:`SkippedVersions` remembers."""

SKIPPED_VERSION_INTERVAL_MS: Final = 60_000
"""How often :meth:`SkippedVersions.due` reports one (scope, type, version) at most."""

_log = logging.getLogger(__name__)


class SkippedVersions:
    """Tells an operator, without flooding the log, that records are skipped because they name another version of their
    event type than the one consumed here (for example after a replay or a reset that reads records of an older
    version): :meth:`first` is true once for each (scope, type, version), :meth:`due` at most once per
    :data:`SKIPPED_VERSION_INTERVAL_MS` for each.

    Each mode remembers at most :data:`MAX_SKIPPED_VERSIONS` of them, so a publisher that sends endless distinct
    versions cannot grow it. When one is full it says so once, at info, and stops adding: a further first skip is not
    reported."""

    def __init__(self) -> None:
        self._seen: set[tuple[str, str, int]] = set()
        self._last: dict[tuple[str, str, int], int] = {}
        self._full = False

    def __len__(self) -> int:
        return len(self._seen)

    def first(self, scope: str, type_: str, version: int) -> bool:
        key = (scope, type_, version)
        if key in self._seen:
            return False
        if len(self._seen) >= MAX_SKIPPED_VERSIONS:
            self._announce_full()
            return False
        self._seen.add(key)
        return True

    def due(self, scope: str, type_: str, version: int, now_ms: int) -> bool:
        """True when (scope, type, version) was not reported within the last interval before ``now_ms`` (it then counts
        as reported now); false for a new one once the table is full."""
        key = (scope, type_, version)
        before = self._last.get(key)
        if before is None and len(self._last) >= MAX_SKIPPED_VERSIONS:
            self._announce_full()
            return False
        if before is None or now_ms - before >= SKIPPED_VERSION_INTERVAL_MS:
            self._last[key] = now_ms
            return True
        return False

    def _announce_full(self) -> None:
        if not self._full:
            self._full = True
            _log.info("too many distinct skipped event versions; further first skips are not reported")
