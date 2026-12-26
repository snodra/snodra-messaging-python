"""The service's message types (the contract's "The service's types"). A payload the contract leaves open ("any JSON
value") is a ``RawJson``, so it is read whole."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from snodra import RawJson, message_type

SCHEMAS = Path(__file__).resolve().parents[2] / "schemas"
"""The shared schema files of the conformance contract (``contract/overrides/`` of snodra-conformance), vendored
byte for byte: the service declares each as the override of its type."""


def _schema(name: str) -> Path:
    return SCHEMAS / f"{name}.schema.json"


@message_type(
    "conformance.Echo", schema=_schema("conformance.Echo.v1"), response_schema=_schema("conformance.Echo.Response.v1")
)
class Echo(RawJson):
    """Answers what it got (command)."""


@message_type(
    "conformance.EchoQuery",
    schema=_schema("conformance.EchoQuery.v1"),
    response_schema=_schema("conformance.EchoQuery.Response.v1"),
)
class EchoQuery(RawJson):
    """Echo as a query."""


@message_type(
    "conformance.Done", schema=_schema("conformance.Done.v1"), response_schema=_schema("conformance.Done.Response.v1")
)
class Done(RawJson):
    """A command without a result."""


@message_type("conformance.Versioned", version=2, schema=_schema("conformance.Versioned.v2"))
class Versioned(RawJson):
    """A command at payload version 2 whose reply, ``VersionedAnswer``, is at response version 3."""


@message_type("conformance.VersionedAnswer", version=3, schema=_schema("conformance.VersionedAnswer.v3"))
@dataclass
class VersionedAnswer:
    """The reply of ``Versioned``: its instance id and every request header the handler saw."""

    instance_id: str
    headers: dict[str, str]


@message_type(
    "conformance.Sleep",
    schema=_schema("conformance.Sleep.v1"),
    response_schema=_schema("conformance.Sleep.Response.v1"),
)
@dataclass
class Sleep:
    """Sleeps ``ms``, then answers (command)."""

    ms: int = 0


@message_type(
    "conformance.SleepQuery",
    schema=_schema("conformance.SleepQuery.v1"),
    response_schema=_schema("conformance.SleepQuery.Response.v1"),
)
@dataclass
class SleepQuery:
    """Sleep as a query."""

    ms: int = 0


@message_type(
    "conformance.SharedQuery",
    schema=_schema("conformance.SharedQuery.v1"),
    response_schema=_schema("conformance.SharedQuery.Response.v1"),
)
class SharedQuery(RawJson):
    """A query registered in ``Register.shared_query_types``: other services may own it too."""


@message_type(
    "conformance.Stream",
    schema=_schema("conformance.Stream.v1"),
    response_schema=_schema("conformance.Stream.Response.v1"),
)
@dataclass
class Stream:
    """A streaming query: count items {n: 1..count}, each after delayMs."""

    count: int = 0
    delay_ms: int = 0


@message_type(
    "conformance.Watch",
    schema=_schema("conformance.Watch.v1"),
    response_schema=_schema("conformance.Watch.Response.v1"),
)
@dataclass
class Watch:
    """A subscription query by topic: the initial result {topic, value 0, instanceId}; updates come from Emit."""

    topic: str = ""


@message_type(
    "conformance.Emit", schema=_schema("conformance.Emit.v1"), response_schema=_schema("conformance.Emit.Response.v1")
)
@dataclass
class Emit:
    """Emits each value as an update to every Watch subscription of ``topic``, then completes or fails them."""

    topic: str = ""
    values: list[Any] = field(default_factory=list)
    complete: bool = False
    fail: str | None = None


@dataclass
class WatchInitial:
    """The initial result of a conformance.Watch subscription."""

    topic: str
    value: int
    instance_id: str


@dataclass
class WatchUpdate:
    """One update a conformance.Emit sends to a conformance.Watch subscription."""

    topic: str
    value: Any


@message_type("conformance.runner.ProbeStream")
class ProbeStream(RawJson):
    """A streaming query the runner answers part by part; the service passes the payload unchanged."""


@message_type("conformance.runner.ProbeWatch")
class ProbeWatch(RawJson):
    """A subscription the runner answers part by part; the service passes the payload unchanged."""


@message_type(
    "conformance.Fail", schema=_schema("conformance.Fail.v1"), response_schema=_schema("conformance.Fail.Response.v1")
)
@dataclass
class Fail:
    """Fails as a handler raising an application error."""

    message: str = ""
    details: Any = None


@message_type(
    "conformance.Strict",
    schema=_schema("conformance.Strict.v1"),
    response_schema=_schema("conformance.Strict.Response.v1"),
)
@dataclass
class Strict:
    """A typed payload: anything that does not decode to an integer count is the library's ``INVALID_REQUEST``."""

    count: int


@message_type(
    "conformance.Guarded",
    schema=_schema("conformance.Guarded.v1"),
    response_schema=_schema("conformance.Guarded.Response.v1"),
)
@dataclass
class Guarded:
    """Strict's payload, for an authenticated caller only (command)."""

    count: int


@message_type(
    "conformance.View", schema=_schema("conformance.View.v1"), response_schema=_schema("conformance.View.Response.v1")
)
class View(RawJson):
    """Asks the instance for its own view of its connections (query)."""


@dataclass
class RetryOption:
    """A retry policy for one call."""

    max_attempts: int
    initial_backoff_ms: int | None = None


@message_type(
    "conformance.Send", schema=_schema("conformance.Send.v1"), response_schema=_schema("conformance.Send.Response.v1")
)
@dataclass
class Send:
    """Makes the library send a request as an application would, and reports the outcome (command)."""

    op: str
    target: str
    payload: Any = None
    routing_key: str | None = None
    timeout_ms: int | None = None
    headers: dict[str, str] | None = None
    retry: RetryOption | None = None
    initial_credit: int | None = None
    max_results: int | None = None
    read: int | None = None
    read_delay_ms: int | None = None
    async_: bool = False


@message_type(
    "conformance.Outcome",
    schema=_schema("conformance.Outcome.v1"),
    response_schema=_schema("conformance.Outcome.Response.v1"),
)
@dataclass
class Outcome:
    """The outcome of an asynchronous ``conformance.Send``, waiting up to ``waitMs`` (query)."""

    op_id: str
    wait_ms: int = 0


@message_type(
    "conformance.Relay",
    schema=_schema("conformance.Relay.v1"),
    response_schema=_schema("conformance.Relay.Response.v1"),
)
@dataclass
class Relay:
    """Sends ``payload`` on as a command to the runner's ``Probe`` (``probe``) or ``Missing`` (``missing``)."""

    target: str = "probe"
    payload: Any = None


@message_type("conformance.runner.Probe")
class Probe(RawJson):
    """The runner's command; its payload is the runner's script, passed unchanged."""


@message_type("conformance.runner.ProbeQuery")
class ProbeQuery(RawJson):
    """The runner's query."""


@message_type("conformance.runner.Missing")
class Missing(RawJson):
    """A command nobody handles."""


@dataclass
class RelayAnswer:
    reply: Any


@dataclass
class EchoAnswer:
    payload: Any
    headers: dict[str, str]
    instance_id: str
    request_id: str


@dataclass
class SleepAnswer:
    instance_id: str
    slept_ms: int


@dataclass
class SharedQueryAnswer:
    service: str
    instance_id: str


@dataclass
class StrictAnswer:
    count: int


@dataclass
class GuardedAnswer:
    count: int
    user: str


@dataclass
class NoticeView:
    """One hub notice as ``conformance.View`` lists it."""

    kind: str
    type: str
    payload_version: int
    response_version: int
    event: bool
    message: str


@dataclass
class ViewAnswer:
    service: str
    instance_id: str
    hub_ids: list[str] = field(default_factory=list)
    last_rejection: str | None = None
    subscriptions_served: int = 0
    retry: bool = False
    notices: list[NoticeView] = field(default_factory=list)
    """The hub notices received, oldest first, at most 16."""
