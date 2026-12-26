"""OpenTelemetry instrumentation for the Snodra messaging suite.

Every instrument is created on the meter of scope ``snodra``. The counters and the histograms are recorded where the
library reports them; the gauges are observed at each collection from what the app last sampled in memory (the outbox
as the relay last counted it, the processors as their status last said, the sagas and the overdue deadlines as last
counted), so an export never touches a store.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from typing import TYPE_CHECKING, Final

from opentelemetry import metrics, propagate, trace
from opentelemetry.metrics import CallbackOptions, MeterProvider, Observation
from opentelemetry.trace import SpanKind, TracerProvider
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from snodra import Gauges, Handling, NoTelemetry, ProcessorGauges

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator

    from opentelemetry.context.context import Context
    from opentelemetry.propagators.textmap import TextMapPropagator

SCOPE_NAME: Final = "snodra"

_REQUEST_DURATION: Final = "snodra.hub.client.request.duration"
_HANDLERS_IN_FLIGHT: Final = "snodra.hub.client.handlers.in.flight"
_CONNECTED_HUBS: Final = "snodra.hub.client.connected.hubs"
_TOKEN_FETCHES: Final = "snodra.hub.client.token.fetches"
_CERTIFICATE_ROTATIONS: Final = "snodra.hub.client.certificate.rotations"
_CREDENTIALS_REFRESHES: Final = "snodra.hub.client.credentials.refreshes.sent"
_NOTICES: Final = "snodra.hub.client.notices"
_OUTBOX_PUBLISHED: Final = "snodra.outbox.published"
_OUTBOX_PENDING: Final = "snodra.outbox.pending"
_OUTBOX_OLDEST_AGE: Final = "snodra.outbox.oldest.age"
_EVENTS_CONSUMED: Final = "snodra.events.consumed"
_EVENT_HANDLER_DURATION: Final = "snodra.event.handler.duration"
_PROCESSOR_STATE: Final = "snodra.processor.state"
_PROCESSOR_LAG: Final = "snodra.processor.lag"
_DEAD_LETTERS: Final = "snodra.dead.letters"
_SAGAS_STARTED: Final = "snodra.sagas.started"
_SAGAS_ENDED: Final = "snodra.sagas.ended"
_SAGA_EVENTS: Final = "snodra.saga.events"
_SAGAS_ACTIVE: Final = "snodra.sagas.active"
_SAGA_DISPATCH_PENDING: Final = "snodra.saga.dispatch.pending"
_SAGA_COMMAND_FAILURES: Final = "snodra.saga.command.failures"
_DEADLINES_FIRED: Final = "snodra.deadlines.fired"
_DEADLINES_DUE: Final = "snodra.deadlines.due"
_EXTERNAL_CALLS: Final = "snodra.external.calls"

_DURATION_BOUNDARIES: Final = (
    0.001,
    0.0025,
    0.005,
    0.01,
    0.025,
    0.05,
    0.1,
    0.25,
    0.5,
    1.0,
    2.5,
    5.0,
    10.0,
    30.0,
    60.0,
)

_TOKEN_RESULTS: Final = ("ok", "http_error", "oauth_error", "io_error", "bad_response")
_SEND_OUTCOMES: Final = ("ok", "failed")
_PROCESSOR_STATES: Final = ("starting", "running", "paused", "failing", "stopped")


class Observability(NoTelemetry):
    """The :class:`snodra.Telemetry` on OpenTelemetry: metrics and traces with the standard Snodra instrument names.

    It asks for the outbox gauges (:attr:`counts_outbox`): the outbox relay then counts the outbox in the message store
    at most every 5 seconds. It asks for the saga gauges (:attr:`counts_sagas`): an app with sagas then counts its live
    instances and pending dispatch entries every 15 seconds, and the deadline scheduler the overdue deadlines after a
    poll. The saga counters carry no description.

    A segment that leaves a processor's assignment reads 0 at the next collection, then its lag series ends; that 0 is
    observed once per ``Observability``, so with several metric readers on one meter provider only the reader that
    collects first sees it.
    """

    counts_outbox = True
    """The outbox gauges are wanted: the relay counts the outbox for them."""

    counts_sagas = True
    """The saga gauges are wanted: an app with sagas counts them in the message store."""

    def __init__(
        self,
        *,
        meter_provider: MeterProvider | None = None,
        tracer_provider: TracerProvider | None = None,
        propagator: TextMapPropagator | None = None,
    ) -> None:
        mp = meter_provider or metrics.get_meter_provider()
        tp = tracer_provider or trace.get_tracer_provider()
        self._meter = mp.get_meter(SCOPE_NAME)
        self._tracer = tp.get_tracer(SCOPE_NAME)
        self._propagator = propagator

        self._duration = self._meter.create_histogram(
            _REQUEST_DURATION,
            unit="s",
            description="Commands and queries sent through the hub, from the call to its result (retries included), "
            "per kind, type and outcome",
            explicit_bucket_boundaries_advisory=_DURATION_BOUNDARIES,
        )
        self._tokens = self._meter.create_counter(
            _TOKEN_FETCHES,
            description="Access token fetches by result",
        )
        self._rotations = self._meter.create_counter(
            _CERTIFICATE_ROTATIONS,
            description="Client certificate pairs adopted from the files",
        )
        self._refreshes = self._meter.create_counter(
            _CREDENTIALS_REFRESHES,
            description="ClientMessage.credentials written to the hubs",
        )
        # Its series start with their first notice: the types are the contracts this instance uses.
        self._notices = self._meter.create_counter(
            _NOTICES,
            description="Notices received from the hubs about a contract this instance uses, per kind (deprecated, "
            "incompatible, unknown) and type",
        )

        self._published = self._meter.create_counter(
            _OUTBOX_PUBLISHED,
            description="Outbox send attempts by outcome",
        )
        self._consumed = self._meter.create_counter(
            _EVENTS_CONSUMED,
            description="Records consumed per event processor, by final outcome",
        )
        self._handled = self._meter.create_histogram(
            _EVENT_HANDLER_DURATION,
            unit="s",
            description="Stage-1 handling time of a consumed record",
            explicit_bucket_boundaries_advisory=_DURATION_BOUNDARIES,
        )

        # The saga counters carry no description.
        self._sagas_started = self._meter.create_counter(_SAGAS_STARTED)
        self._sagas_ended = self._meter.create_counter(_SAGAS_ENDED)
        self._saga_events = self._meter.create_counter(_SAGA_EVENTS)
        self._deadlines_fired = self._meter.create_counter(_DEADLINES_FIRED)
        self._external_calls = self._meter.create_counter(_EXTERNAL_CALLS)
        self._saga_command_failures = self._meter.create_counter(_SAGA_COMMAND_FAILURES)

        for result in _TOKEN_RESULTS:
            self._tokens.add(0, {"result": result})
        self._rotations.add(0)
        self._refreshes.add(0)

        self._read: Callable[[], Gauges] | None = None
        self._lock = threading.Lock()
        self._outbox_zeroed = False
        self._assigned: set[tuple[str, str]] = set()

    def _resolved_propagator(self) -> TextMapPropagator:
        if self._propagator is not None:
            return self._propagator
        p = propagate.get_global_textmap()
        if p.fields:
            return p
        return TraceContextTextMapPropagator()

    def request_done(self, kind: str, type_: str, outcome: str, seconds: float) -> None:
        self._duration.record(
            seconds,
            attributes={"kind": kind, "type": type_, "outcome": outcome},
        )

    def token_fetched(self, result: str) -> None:
        self._tokens.add(1, attributes={"result": result})

    def certificate_rotated(self) -> None:
        self._rotations.add(1)

    def credentials_refresh_sent(self) -> None:
        self._refreshes.add(1)

    def notice_received(self, kind: str, type_: str) -> None:
        self._notices.add(1, attributes={"kind": kind, "type": type_})

    def outbox_published(self, outcome: str) -> None:
        self._published.add(1, attributes={"outcome": outcome})

    def event_consumed(self, processor: str, type_: str, outcome: str) -> None:
        self._consumed.add(1, attributes={"processor": processor, "type": type_, "outcome": outcome})

    def event_handled(self, processor: str, type_: str, seconds: float) -> None:
        self._handled.record(seconds, attributes={"processor": processor, "type": type_})

    def saga_started(self, type_: str) -> None:
        self._sagas_started.add(1, attributes={"type": type_})

    def saga_ended(self, type_: str) -> None:
        self._sagas_ended.add(1, attributes={"type": type_})

    def saga_event(self, type_: str, outcome: str) -> None:
        self._saga_events.add(1, attributes={"type": type_, "outcome": outcome})

    def deadline_fired(self, name: str) -> None:
        self._deadlines_fired.add(1, attributes={"name": name})

    def external_call(self, handler: str, outcome: str) -> None:
        self._external_calls.add(1, attributes={"handler": handler, "outcome": outcome})

    def saga_command_failure(self, command_type: str, reason: str) -> None:
        self._saga_command_failures.add(1, attributes={"type": command_type, "reason": reason})

    def observe_gauges(self, read: Callable[[], Gauges]) -> None:
        self._read = read

        def observe_handlers(options: CallbackOptions) -> Iterable[Observation]:
            if self._read is not None:
                try:
                    yield Observation(self._read().handlers_in_flight)
                except Exception:
                    yield Observation(0)

        def observe_hubs(options: CallbackOptions) -> Iterable[Observation]:
            if self._read is not None:
                try:
                    yield Observation(self._read().connected_hubs)
                except Exception:
                    yield Observation(0)

        self._meter.create_observable_gauge(
            _HANDLERS_IN_FLIGHT,
            callbacks=[observe_handlers],
            description="Incoming hub requests being handled or waiting for a handler permit",
        )
        self._meter.create_observable_gauge(
            _CONNECTED_HUBS,
            callbacks=[observe_hubs],
            description="Hubs with an acknowledged stream",
        )
        self._meter.create_observable_gauge(
            _OUTBOX_PENDING,
            callbacks=[self._observe_pending],
            description="Outbox documents not yet published (and not given up on)",
        )
        self._meter.create_observable_gauge(
            _OUTBOX_OLDEST_AGE,
            callbacks=[self._observe_oldest_age],
            unit="s",
            description="Age of the oldest unpublished outbox document, 0 when none",
        )
        self._meter.create_observable_gauge(
            _PROCESSOR_STATE,
            callbacks=[self._observe_state],
            description="1 for the processor's current state",
        )
        self._meter.create_observable_gauge(
            _PROCESSOR_LAG,
            callbacks=[self._observe_lag],
            description="Records behind the head per assigned segment",
        )
        self._meter.create_observable_gauge(
            _DEAD_LETTERS,
            callbacks=[self._observe_dead_letters],
            description="Dead letters of the processor (mode collection)",
        )
        self._meter.create_observable_gauge(
            _SAGAS_ACTIVE,
            callbacks=[self._observe_sagas_active],
            description="Live (not ended) saga instances",
        )
        self._meter.create_observable_gauge(
            _SAGA_DISPATCH_PENDING,
            callbacks=[self._observe_saga_dispatch_pending],
            description="Commands and events saga handlers recorded that the relay has not dispatched yet "
            "(and not given up on)",
        )
        self._meter.create_observable_gauge(
            _DEADLINES_DUE,
            callbacks=[self._observe_deadlines_due],
            description="Scheduled deadlines past their due time",
        )

    def _gauges(self) -> Gauges | None:
        read = self._read
        if read is None:
            return None
        try:
            return read()
        except Exception:
            return None

    def _observe_pending(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        if gauges is None or not gauges.outbox_counted:
            return
        with self._lock:
            zero = not self._outbox_zeroed
            self._outbox_zeroed = True
        if zero:
            # Both send outcomes exist from the relay's first count, at 0 until a send. This adds to a synchronous
            # counter from inside an observable callback, during a collection: it relies on the OpenTelemetry SDK
            # taking no lock there (its measurement consumer records a synchronous measurement without the
            # collection lock). test_the_outbox_series_exist_once_the_relay_counted fails on a timeout if one does.
            for outcome in _SEND_OUTCOMES:
                self._published.add(0, {"outcome": outcome})
        yield Observation(gauges.outbox_pending)

    def _observe_oldest_age(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        if gauges is not None and gauges.outbox_counted:
            yield Observation(max(0.0, gauges.outbox_oldest_age))

    def _observe_state(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        for processor in () if gauges is None else gauges.processors:
            for state in _PROCESSOR_STATES:
                value = 1 if processor.state == state else 0
                yield Observation(value, {"processor": processor.processor, "state": state})

    def _observe_lag(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        processors: tuple[ProcessorGauges, ...] = () if gauges is None else gauges.processors
        assigned: set[tuple[str, str]] = set()
        for processor in processors:
            for segment, lag in processor.lag.items():
                assigned.add((processor.processor, segment))
                if lag >= 0:
                    yield Observation(lag, {"processor": processor.processor, "segment": segment})
        with self._lock:
            departed = self._assigned - assigned
            self._assigned = assigned
        # A series that stopped at its last value would read, next to the new owner's, as a lag nobody has.
        for processor_name, segment in sorted(departed):
            yield Observation(0, {"processor": processor_name, "segment": segment})

    def _observe_dead_letters(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        for processor in () if gauges is None else gauges.processors:
            yield Observation(processor.dead_letters, {"processor": processor.processor})

    def _observe_sagas_active(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        if gauges is None or not gauges.sagas_counted:
            return
        for saga_type, count in gauges.sagas_active.items():
            yield Observation(count, {"type": saga_type})

    def _observe_saga_dispatch_pending(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        if gauges is not None and gauges.sagas_counted:
            yield Observation(gauges.saga_dispatch_pending)

    def _observe_deadlines_due(self, options: CallbackOptions) -> Iterable[Observation]:
        gauges = self._gauges()
        for name, count in {} if gauges is None else gauges.deadlines_due.items():
            yield Observation(count, {"name": name})

    @contextmanager
    def handling(self, h: Handling) -> Iterator[None]:
        parent_ctx: Context | None = None
        if h.traceparent is not None:
            carrier = {"traceparent": h.traceparent}
            if h.tracestate is not None:
                carrier["tracestate"] = h.tracestate
            parent_ctx = self._resolved_propagator().extract(carrier=carrier)
        with self._tracer.start_as_current_span(
            h.type,
            context=parent_ctx,
            kind=SpanKind.SERVER,
            record_exception=True,
            set_status_on_exception=True,
        ):
            yield

    def inject(self, headers: dict[str, str]) -> None:
        self._resolved_propagator().inject(headers)


__all__ = ["SCOPE_NAME", "Observability"]
