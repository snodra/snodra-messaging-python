"""Registration checks and acknowledgement shared by the test hubs.

The checks name a gRPC status by its name (``"INVALID_ARGUMENT"``), so this module needs no gRPC: each hub maps
the name onto its own transport's status type.
"""

from __future__ import annotations

import itertools
import json
from collections.abc import Sequence
from typing import Final, NamedTuple, Protocol

from snodra._hubpb import hub_pb2

_HUB_SERVICE: Final = "snodra-server"
_HUB_INSTANCE_PREFIX: Final = "snodra-server/"
_NOT_A_REGISTER: Final = "first message must be Register"

Refusal = tuple[str, str]
"""A gRPC status name and its text: the shared checks name a status, a caller maps it to its own type."""


def _check_first(m: hub_pb2.ClientMessage) -> Refusal | None:
    """snodra-server's handshake checks of a stream's first frame (before the type lists)."""
    if m.WhichOneof("message") != "register":
        return "FAILED_PRECONDITION", _NOT_A_REGISTER
    r = m.register
    if not r.instance_id or not r.service_name:
        return "INVALID_ARGUMENT", "Register.instance_id and Register.service_name must not be empty"
    if r.instance_id.startswith(_HUB_INSTANCE_PREFIX):
        return (
            "INVALID_ARGUMENT",
            f"Register.instance_id must not start with {_HUB_INSTANCE_PREFIX}: the hub's own requests use it",
        )
    if r.service_name == _HUB_SERVICE:
        return (
            "INVALID_ARGUMENT",
            f"Register.service_name must not be {_HUB_SERVICE}: the hub's own requests use it",
        )
    if r.initial_permits == 0:
        return "INVALID_ARGUMENT", "Register.initial_permits must be at least 1"
    return None


def _check_types(r: hub_pb2.Register) -> Refusal | None:
    """snodra-server's checks of a ``Register``'s type lists, run on every ``Register``, in its order."""
    seen: dict[str, tuple[str, bool]] = {}  # type -> (kind, shared)
    listed = itertools.chain(
        ((t, "command", False) for t in r.command_types),
        ((t, "query", False) for t in r.query_types),
        ((t, "query", True) for t in r.shared_query_types),
    )
    for t, kind, shared in listed:
        prev_kind, prev_shared = seen.setdefault(t, (kind, shared))
        if prev_shared != shared:
            return (
                "INVALID_ARGUMENT",
                f"type {t} listed as a shared query type and as a command or exclusive query",
            )
        if prev_kind != kind:
            return "INVALID_ARGUMENT", f"type {t} listed as both command and query"
    for t in sorted(set(r.subscription_query_types)):
        if seen.get(t, ("", False))[0] != "query":
            return (
                "INVALID_ARGUMENT",
                f"type {t} listed as a subscription type but not as a query type",
            )
    return None


MAX_SCHEMA_BYTES: Final = 64 * 1024
MAX_SCHEMA_DEPTH: Final = 100


def _bracket_depth(text: str) -> int:
    depth = deepest = 0
    in_string = escaped = False
    for c in text:
        if in_string:
            if escaped:
                escaped = False
            elif c == "\\":
                escaped = True
            elif c == '"':
                in_string = False
        elif c == '"':
            in_string = True
        elif c in "{[":
            depth += 1
            deepest = max(deepest, depth)
        elif c in "}]" and depth > 0:
            depth -= 1
    return deepest


def _no_constant(name: str) -> object:
    raise ValueError(name)


def _canonical(schema: bytes) -> str:
    """A schema document as the hub stores it: its canonical text, or the reason it is refused."""
    if len(schema) > MAX_SCHEMA_BYTES:
        raise ValueError("schema document is larger than 64 KiB")
    try:
        text = schema.decode("utf-8")
    except UnicodeDecodeError:
        raise ValueError("schema document is not valid JSON") from None
    if _bracket_depth(text) > MAX_SCHEMA_DEPTH:
        raise ValueError("schema document is nested deeper than 100 levels")
    try:
        value = json.loads(text, parse_constant=_no_constant)
    except (ValueError, RecursionError):
        raise ValueError("schema document is not valid JSON") from None
    if not isinstance(value, dict):
        raise ValueError("schema document's top level is not a JSON object")
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _version(v: int) -> int:
    return v or 1


class LiveContract(NamedTuple):
    """A contract of a ``Register`` the hub accepted, its schemas canonical and its versions resolved (0 reads as 1)."""

    type: str
    kind: int
    shared: bool
    subscription: bool
    payload_version: int
    response_version: int
    payload_schema: str
    response_schema: str
    schema_override: bool


class LiveEvent(NamedTuple):
    """An event contract of a ``Register`` the hub accepted."""

    type: str
    payload_version: int
    payload_schema: str
    schema_override: bool


def _label(c: LiveContract) -> str:
    return f"{c.type} (payload {c.payload_version}, response {c.response_version})"


def _event_label(e: LiveEvent) -> str:
    return f"event {e.type} (payload {e.payload_version})"


class _Refused(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.refusal: Refusal = (code, message)


def _declared(r: hub_pb2.Register) -> tuple[list[LiveContract], list[LiveEvent]]:
    """snodra-server's ``validated_registration``: the contracts' kinds and schemas, canonicalised, before any list is
    looked at. Raises :class:`_Refused`."""
    contracts: list[LiveContract] = []
    for c in r.contracts:
        payload, response = _version(c.payload_version), _version(c.response_version)
        label = f"{c.type} (payload {payload}, response {response})"
        if c.kind not in (hub_pb2.CONTRACT_KIND_COMMAND, hub_pb2.CONTRACT_KIND_QUERY):
            raise _Refused("INVALID_ARGUMENT", f"{label} has no kind: a contract is a command or a query")
        try:
            payload_schema, response_schema = _canonical(c.payload_schema), _canonical(c.response_schema)
        except ValueError as e:
            raise _Refused("INVALID_ARGUMENT", f"{label}: {e}") from None
        contracts.append(
            LiveContract(
                c.type, c.kind, c.shared, c.subscription, payload, response, payload_schema, response_schema,
                c.schema_override,
            )
        )  # fmt: skip
    events: list[LiveEvent] = []
    for ev in r.event_contracts:
        if not ev.type:
            raise _Refused(
                "INVALID_ARGUMENT",
                "event contract has no type: a consumer must name the event type it registers",
            )
        version = _version(ev.payload_version)
        try:
            schema = _canonical(ev.payload_schema)
        except ValueError as err:
            raise _Refused("INVALID_ARGUMENT", f"event {ev.type} (payload {version}): {err}") from None
        events.append(LiveEvent(ev.type, version, schema, ev.schema_override))
    return contracts, events


class Holder(Protocol):
    contracts: list[LiveContract]
    events: list[LiveEvent]


def _check_contracts(
    r: hub_pb2.Register, contracts: list[LiveContract], events: list[LiveEvent], live: Sequence[Holder]
) -> Refusal | None:
    """snodra-server's ``register_contracts`` rules for the contracts, after the type lists passed: one contract per
    listed type and none for another, the flags agreeing with the lists, one contract per event type, and no live
    contract with another schema (``live``: the streams that hold one, the registering one included)."""
    commands = set(r.command_types)
    exclusive = commands | set(r.query_types)
    shared = set(r.shared_query_types)
    subscriptions = set(r.subscription_query_types)
    contracted: set[str] = set()
    for c in contracts:
        if c.type not in exclusive and c.type not in shared:
            return (
                "INVALID_ARGUMENT",
                f"{_label(c)} names a type that is not declared as a command or query",
            )
        if (
            (c.kind == hub_pb2.CONTRACT_KIND_COMMAND) != (c.type in commands)
            or c.shared != (c.type in shared)
            or c.subscription != (c.type in subscriptions)
        ):
            return (
                "INVALID_ARGUMENT",
                f"{_label(c)} disagrees with its declared kind, shared or subscription flag",
            )
        if c.type in contracted:
            return "INVALID_ARGUMENT", f"{_label(c)} is declared more than once: a type has one contract"
        contracted.add(c.type)
    for t in sorted(exclusive | shared):
        if t not in contracted:
            return (
                "INVALID_ARGUMENT",
                f"type {t} is declared without a contract; this hub's catalogue requires one contract per handled "
                "type (upgrade the library or set SNODRA_SERVER_CATALOG=off)",
            )
    changed = "already has a live definition with a different schema; a changed schema needs a new version"
    for c in contracts:
        for other in live:
            if any(
                (o.type, o.payload_version, o.response_version) == (c.type, c.payload_version, c.response_version)
                and (o.payload_schema, o.response_schema) != (c.payload_schema, c.response_schema)
                for o in other.contracts
            ):
                return "FAILED_PRECONDITION", f"{_label(c)} {changed}"
    seen: set[str] = set()
    for e in events:
        if e.type in seen:
            return (
                "INVALID_ARGUMENT",
                f"{_event_label(e)} is declared more than once: an event type has one contract",
            )
        seen.add(e.type)
        for other in live:
            if any(
                (o.type, o.payload_version) == (e.type, e.payload_version) and o.payload_schema != e.payload_schema
                for o in other.events
            ):
                return "FAILED_PRECONDITION", f"{_event_label(e)} {changed}"
    return None


def ack(
    hub_id: str,
    *,
    interval_ms: int = 3000,
    timeout_ms: int = 10000,
    default_ms: int = 5000,
    max_ms: int = 60000,
    type_timeouts_ms: dict[str, int] | None = None,
) -> hub_pb2.RegisterAck:
    """A ``RegisterAck`` with snodra-server's defaults: heartbeat every 3 s, eviction after 10 s, request timeout
    5 s clamped at 60 s, context ``default``."""
    return hub_pb2.RegisterAck(
        hub_id=hub_id,
        heartbeat_interval_ms=interval_ms,
        heartbeat_timeout_ms=timeout_ms,
        default_timeout_ms=default_ms,
        max_timeout_ms=max_ms,
        context="default",
        type_timeouts_ms=type_timeouts_ms or {},
    )
