"""A telemetry that records every hook it is given, for the tests that check what the library counts."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from snodra import NoTelemetry


@dataclass
class RequestRecord:
    kind: str
    type_: str
    outcome: str
    seconds: float


class TelemetryRecorder(NoTelemetry):
    def __init__(self) -> None:
        self.requests: list[RequestRecord] = []
        self.token_fetches: list[str] = []
        self.certificate_rotations: int = 0
        self.credentials_refreshes: int = 0
        self.gauge_reader: Any = None
        self.injected: list[dict[str, str]] = []
        self.inject_callback: Any = None
        self.published: list[str] = []
        self.consumed: list[tuple[str, str, str]] = []
        self.handled: list[tuple[str, str, float]] = []
        self.sagas_started: list[str] = []
        self.sagas_ended: list[str] = []
        self.saga_events: list[tuple[str, str]] = []
        self.deadlines_fired: list[str] = []
        self.external_calls: list[tuple[str, str]] = []
        self.command_failures: list[tuple[str, str]] = []

    def saga_started(self, type_: str) -> None:
        self.sagas_started.append(type_)

    def saga_ended(self, type_: str) -> None:
        self.sagas_ended.append(type_)

    def saga_event(self, type_: str, outcome: str) -> None:
        self.saga_events.append((type_, outcome))

    def deadline_fired(self, name: str) -> None:
        self.deadlines_fired.append(name)

    def external_call(self, handler: str, outcome: str) -> None:
        self.external_calls.append((handler, outcome))

    def saga_command_failure(self, command_type: str, reason: str) -> None:
        self.command_failures.append((command_type, reason))

    def outbox_published(self, outcome: str) -> None:
        self.published.append(outcome)

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        self.consumed.append((processor, type_, outcome))

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        self.handled.append((processor, type_, seconds))

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        self.requests.append(RequestRecord(kind, type_, outcome, seconds))

    def token_fetched(self, result: str) -> None:
        self.token_fetches.append(result)

    def certificate_rotated(self) -> None:
        self.certificate_rotations += 1

    def credentials_refresh_sent(self) -> None:
        self.credentials_refreshes += 1

    def observe_gauges(self, read: Any) -> None:
        self.gauge_reader = read

    def inject(self, headers: dict[str, str]) -> None:
        self.injected.append(dict(headers))
        if self.inject_callback:
            self.inject_callback(headers)
