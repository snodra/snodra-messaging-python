"""Tests of the OpenTelemetry observability distribution."""

from __future__ import annotations

from typing import Any

import pytest
from fakehub import FakeHub, forward
from helpers import WatchInitial, WatchOrders, WatchUpdate, acknowledged, eventually, new_app
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import (
    Gauge,
    Histogram,
    HistogramDataPoint,
    InMemoryMetricReader,
    NumberDataPoint,
    Sum,
)
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from snodra import Gauges, Handling, JsonCodec, ProcessorGauges
from snodra._hubpb import hub_pb2
from snodra_observability import SCOPE_NAME, Observability


def test_instrument_names_and_labels() -> None:
    reader = InMemoryMetricReader()
    mp = MeterProvider(metric_readers=[reader])
    obs = Observability(meter_provider=mp)

    obs.request_done("command", "orders.PlaceOrder", "ok", 0.03)
    obs.request_done("query", "orders.GetOrder", "timeout", 2.0)
    obs.token_fetched("ok")
    obs.token_fetched("ok")
    obs.token_fetched("oauth_error")
    obs.certificate_rotated()
    obs.credentials_refresh_sent()
    obs.credentials_refresh_sent()

    calls = 0

    def read_gauges() -> Gauges:
        nonlocal calls
        calls += 1
        return Gauges(handlers_in_flight=3, connected_hubs=2)

    obs.observe_gauges(read_gauges)

    data = reader.get_metrics_data()
    assert data is not None

    by_name = {}
    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            assert sm.scope.name == SCOPE_NAME
            for m in sm.metrics:
                by_name[m.name] = m

    # 1. Histogram
    h_metric = by_name["snodra.hub.client.request.duration"]
    assert h_metric.unit == "s"
    assert h_metric.description == (
        "Commands and queries sent through the hub, from the call to its result (retries included), "
        "per kind, type and outcome"
    )
    expected_bounds = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)
    assert isinstance(h_metric.data, Histogram)
    data_points = list(h_metric.data.data_points)
    assert len(data_points) == 2
    for dp in data_points:
        assert isinstance(dp, HistogramDataPoint)
        assert tuple(dp.explicit_bounds) == expected_bounds
        assert dp.count == 1
        if dp.attributes == {"kind": "command", "type": "orders.PlaceOrder", "outcome": "ok"}:
            assert abs(dp.sum - 0.03) < 1e-6
        elif dp.attributes == {"kind": "query", "type": "orders.GetOrder", "outcome": "timeout"}:
            assert abs(dp.sum - 2.0) < 1e-6
        else:
            pytest.fail(f"unexpected attributes {dp.attributes}")

    # 2. Gauges
    handlers_gauge = by_name["snodra.hub.client.handlers.in.flight"]
    assert handlers_gauge.description == "Incoming hub requests being handled or waiting for a handler permit"
    assert handlers_gauge.unit == ""
    assert isinstance(handlers_gauge.data, Gauge)
    assert len(handlers_gauge.data.data_points) == 1
    dp_handlers = handlers_gauge.data.data_points[0]
    assert isinstance(dp_handlers, NumberDataPoint)
    assert dp_handlers.value == 3

    hubs_gauge = by_name["snodra.hub.client.connected.hubs"]
    assert hubs_gauge.description == "Hubs with an acknowledged stream"
    assert hubs_gauge.unit == ""
    assert isinstance(hubs_gauge.data, Gauge)
    assert len(hubs_gauge.data.data_points) == 1
    dp_hubs = hubs_gauge.data.data_points[0]
    assert isinstance(dp_hubs, NumberDataPoint)
    assert dp_hubs.value == 2

    # 3. Counters
    tokens_metric = by_name["snodra.hub.client.token.fetches"]
    assert tokens_metric.description == "Access token fetches by result"
    assert isinstance(tokens_metric.data, Sum)
    token_points: dict[str, int] = {}
    for pt in tokens_metric.data.data_points:
        assert isinstance(pt, NumberDataPoint)
        assert pt.attributes is not None
        assert isinstance(pt.value, int)
        token_points[str(pt.attributes["result"])] = pt.value
    assert token_points == {
        "ok": 2,
        "oauth_error": 1,
        "http_error": 0,
        "io_error": 0,
        "bad_response": 0,
    }

    rotations_metric = by_name["snodra.hub.client.certificate.rotations"]
    assert rotations_metric.description == "Client certificate pairs adopted from the files"
    assert isinstance(rotations_metric.data, Sum)
    assert len(rotations_metric.data.data_points) == 1
    dp_rotations = rotations_metric.data.data_points[0]
    assert isinstance(dp_rotations, NumberDataPoint)
    assert dp_rotations.value == 1

    refreshes_metric = by_name["snodra.hub.client.credentials.refreshes.sent"]
    assert refreshes_metric.description == "ClientMessage.credentials written to the hubs"
    assert isinstance(refreshes_metric.data, Sum)
    assert len(refreshes_metric.data.data_points) == 1
    dp_refreshes = refreshes_metric.data.data_points[0]
    assert isinstance(dp_refreshes, NumberDataPoint)
    assert dp_refreshes.value == 2


def test_the_handler_span_is_a_child_of_the_incoming_traceparent() -> None:
    trace_id = "4bf92f3577b34da6a3ce929d0e0e4736"
    parent_id = "00f067aa0ba902b7"
    incoming_tp = f"00-{trace_id}-{parent_id}-01"

    exporter = InMemorySpanExporter()
    tp = TracerProvider()
    tp.add_span_processor(SimpleSpanProcessor(exporter))
    propagator = TraceContextTextMapPropagator()

    obs = Observability(
        tracer_provider=tp,
        meter_provider=MeterProvider(),
        propagator=propagator,
    )

    h = Handling(
        type="orders.PlaceOrder",
        kind="command",
        traceparent=incoming_tp,
        tracestate="v=1",
    )

    headers: dict[str, str] = {}
    with obs.handling(h):
        obs.inject(headers)

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.name == "orders.PlaceOrder"
    assert span.kind == SpanKind.SERVER
    assert span.instrumentation_scope is not None
    assert span.instrumentation_scope.name == "snodra"
    assert format(span.context.trace_id, "032x") == trace_id
    assert span.parent is not None
    assert format(span.parent.span_id, "016x") == parent_id
    assert span.parent.is_remote is True
    child_span_id = format(span.context.span_id, "016x")
    assert headers["traceparent"] == f"00-{trace_id}-{child_span_id}-01"
    assert headers["tracestate"] == "v=1"


async def test_subscription_admission_creates_no_span_and_the_handler_span_is_scoped_snodra() -> None:
    exporter = InMemorySpanExporter()
    tp = TracerProvider()
    tp.add_span_processor(SimpleSpanProcessor(exporter))
    obs = Observability(tracer_provider=tp, meter_provider=MeterProvider())
    hub = await FakeHub.start()
    try:
        app = new_app(hub, telemetry=obs)

        @app.subscription_query_handler(update=WatchUpdate)
        async def watch(query: WatchOrders) -> WatchInitial:
            return WatchInitial(query.topic, 0)

        await app.start()
        try:
            s = await acknowledged(hub)
            payload = JsonCodec().encode(WatchOrders("t"))
            await s.send(
                forward(
                    hub_pb2.Request(
                        id="w#1",
                        kind=hub_pb2.QUERY,
                        type="orders.WatchOrders",
                        payload=payload,
                        mode=hub_pb2.SUBSCRIPTION,
                        initial_credit=1,
                    )
                )
            )
            await eventually(lambda: app.subscriptions_served == 1 and not app._dispatcher._subscription_tasks)
            assert exporter.get_finished_spans() == (), "subscription admission creates no span"
            await s.send(
                forward(hub_pb2.Request(id="w#0", kind=hub_pb2.QUERY, type="orders.WatchOrders", payload=payload))
            )
            reply = await s.recv_reply()
            assert reply.request_id == "w#0"
            spans = exporter.get_finished_spans()
            assert len(spans) == 1
            assert (spans[0].name, spans[0].kind) == ("orders.WatchOrders", SpanKind.SERVER)
            assert spans[0].instrumentation_scope is not None
            assert spans[0].instrumentation_scope.name == "snodra"
        finally:
            await app.shutdown(timeout=2.0)
    finally:
        await hub.stop()


def test_a_failed_handling_marks_its_span() -> None:
    exporter = InMemorySpanExporter()
    tp = TracerProvider()
    tp.add_span_processor(SimpleSpanProcessor(exporter))

    obs = Observability(
        tracer_provider=tp,
        meter_provider=MeterProvider(),
    )

    h = Handling(
        type="orders.GetOrder",
        kind="query",
        traceparent=None,
        tracestate=None,
    )

    with pytest.raises(TimeoutError), obs.handling(h):
        raise TimeoutError("handler timed out")

    spans = exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.name == "orders.GetOrder"
    assert span.status.status_code == StatusCode.ERROR
    assert "TimeoutError" in (span.status.description or "")


_BOUNDS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0)
_STATES = ("starting", "running", "paused", "failing", "stopped")


def _collect(reader: InMemoryMetricReader) -> dict[str, Any]:
    data = reader.get_metrics_data()
    assert data is not None
    return {m.name: m for rm in data.resource_metrics for sm in rm.scope_metrics for m in sm.metrics}


def _points(metric: Any) -> dict[tuple[tuple[str, Any], ...], Any]:
    return {tuple(sorted((dp.attributes or {}).items())): dp for dp in metric.data.data_points}


def _values(metric: Any) -> dict[tuple[tuple[str, Any], ...], Any]:
    return {key: dp.value for key, dp in _points(metric).items()}


def test_event_instruments_have_the_documented_names_units_and_attributes() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    assert obs.counts_outbox is True, "the observability package asks the relay for the outbox gauges"

    obs.outbox_published("ok")
    obs.outbox_published("ok")
    obs.outbox_published("failed")
    obs.event_consumed("default", "orders.OrderPlaced", "handled")
    obs.event_consumed("billing", "other", "skipped")
    obs.event_handled("default", "orders.OrderPlaced", 0.03)
    obs.observe_gauges(
        lambda: Gauges(
            handlers_in_flight=0,
            connected_hubs=1,
            outbox_counted=True,
            outbox_pending=4,
            outbox_oldest_age=2.5,
            processors=(ProcessorGauges(processor="default", state="running", lag={"0": 7, "1": -1}, dead_letters=2),),
        )
    )
    metrics = _collect(reader)

    published = metrics["snodra.outbox.published"]
    assert isinstance(published.data, Sum)
    assert published.description == "Outbox send attempts by outcome"
    assert published.unit == ""
    assert _values(published) == {(("outcome", "ok"),): 2, (("outcome", "failed"),): 1}

    consumed = metrics["snodra.events.consumed"]
    assert isinstance(consumed.data, Sum)
    assert consumed.description == "Records consumed per event processor, by final outcome"
    assert _values(consumed) == {
        (("outcome", "handled"), ("processor", "default"), ("type", "orders.OrderPlaced")): 1,
        (("outcome", "skipped"), ("processor", "billing"), ("type", "other")): 1,
    }

    duration = metrics["snodra.event.handler.duration"]
    assert isinstance(duration.data, Histogram)
    assert duration.unit == "s"
    assert duration.description == "Stage-1 handling time of a consumed record"
    ((key, point),) = _points(duration).items()
    assert key == (("processor", "default"), ("type", "orders.OrderPlaced"))
    assert isinstance(point, HistogramDataPoint)
    assert tuple(point.explicit_bounds) == _BOUNDS
    assert point.count == 1
    assert abs(point.sum - 0.03) < 1e-9

    pending = metrics["snodra.outbox.pending"]
    assert isinstance(pending.data, Gauge)
    assert pending.description == "Outbox documents not yet published (and not given up on)"
    assert pending.unit == ""
    assert _values(pending) == {(): 4}

    age = metrics["snodra.outbox.oldest.age"]
    assert isinstance(age.data, Gauge)
    assert age.description == "Age of the oldest unpublished outbox document, 0 when none"
    assert age.unit == "s"
    assert _values(age) == {(): 2.5}

    state = metrics["snodra.processor.state"]
    assert isinstance(state.data, Gauge)
    assert state.description == "1 for the processor's current state"
    assert {key for key in _values(state)} == {(("processor", "default"), ("state", s)) for s in _STATES}

    lag = metrics["snodra.processor.lag"]
    assert isinstance(lag.data, Gauge)
    assert lag.description == "Records behind the head per assigned segment"
    assert _values(lag) == {(("processor", "default"), ("segment", "0")): 7}, "an unknown lag has no series"

    letters = metrics["snodra.dead.letters"]
    assert isinstance(letters.data, Gauge)
    assert letters.description == "Dead letters of the processor (mode collection)"
    assert _values(letters) == {(("processor", "default"),): 2}


def test_processor_state_is_one_for_the_current_state_only() -> None:
    for current in _STATES:
        reader = InMemoryMetricReader()
        obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
        obs.observe_gauges(
            lambda current=current: Gauges(  # type: ignore[misc]
                handlers_in_flight=0,
                connected_hubs=0,
                processors=(ProcessorGauges(processor="mail", state=current, lag={}, dead_letters=0),),
            )
        )
        values = _values(_collect(reader)["snodra.processor.state"])
        assert values == {(("processor", "mail"), ("state", s)): (1 if s == current else 0) for s in _STATES}, current


@pytest.mark.timeout(10)  # a future SDK that locks while a callback adds to a counter hangs instead of failing
def test_the_outbox_series_exist_once_the_relay_counted() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    counted = False
    obs.observe_gauges(lambda: Gauges(handlers_in_flight=0, connected_hubs=0, outbox_counted=counted))
    metrics = _collect(reader)
    assert "snodra.outbox.published" not in metrics
    assert "snodra.outbox.pending" not in metrics
    assert "snodra.outbox.oldest.age" not in metrics

    counted = True
    metrics = _collect(reader)
    assert _values(metrics["snodra.outbox.published"]) == {(("outcome", "ok"),): 0, (("outcome", "failed"),): 0}
    assert _values(metrics["snodra.outbox.pending"]) == {(): 0}
    assert _values(metrics["snodra.outbox.oldest.age"]) == {(): 0.0}


def test_saga_instruments_have_the_documented_names_and_attributes() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    assert obs.counts_sagas is True, "the observability package asks the library for the saga gauges"
    counted = False
    obs.observe_gauges(
        lambda: Gauges(
            handlers_in_flight=0,
            connected_hubs=0,
            sagas_counted=counted,
            sagas_active={"orders": 2, "billing": 0} if counted else {},
            saga_dispatch_pending=3 if counted else 0,
            deadlines_due={"timeout": 1, "reminder": 0} if counted else {},
        )
    )
    saga_names = (
        "snodra.sagas.started",
        "snodra.sagas.ended",
        "snodra.saga.events",
        "snodra.deadlines.fired",
        "snodra.external.calls",
        "snodra.saga.command.failures",
        "snodra.sagas.active",
        "snodra.saga.dispatch.pending",
        "snodra.deadlines.due",
    )
    before = _collect(reader)
    assert [name for name in saga_names if name in before] == [], "no saga series before a saga or a count"

    obs.saga_started("orders")
    obs.saga_started("orders")
    obs.saga_ended("orders")
    for outcome in ("handled", "no_match", "conflict", "parked"):
        obs.saga_event("orders", outcome)
    obs.deadline_fired("timeout")
    for outcome in ("succeeded", "replayed", "failed", "retryable", "unknown"):
        obs.external_call("Payments.charge", outcome)
    obs.saga_command_failure("orders.ChargeCard", "NO_HANDLER")
    obs.saga_command_failure("orders.OrderShipped", "INVALID")
    counted = True
    metrics = _collect(reader)

    counters = {
        "snodra.sagas.started": {(("type", "orders"),): 2},
        "snodra.sagas.ended": {(("type", "orders"),): 1},
        "snodra.saga.events": {
            (("outcome", o), ("type", "orders")): 1 for o in ("handled", "no_match", "conflict", "parked")
        },
        "snodra.deadlines.fired": {(("name", "timeout"),): 1},
        "snodra.external.calls": {
            (("handler", "Payments.charge"), ("outcome", o)): 1
            for o in ("succeeded", "replayed", "failed", "retryable", "unknown")
        },
        "snodra.saga.command.failures": {
            (("reason", "NO_HANDLER"), ("type", "orders.ChargeCard")): 1,
            (("reason", "INVALID"), ("type", "orders.OrderShipped")): 1,
        },
    }
    for name, values in counters.items():
        metric = metrics[name]
        assert isinstance(metric.data, Sum), name
        assert metric.data.is_monotonic, name
        assert (metric.description, metric.unit) == ("", ""), f"{name} has no description, as the reference"
        assert _values(metric) == values, name

    gauges = {
        "snodra.sagas.active": (
            "Live (not ended) saga instances",
            {(("type", "orders"),): 2, (("type", "billing"),): 0},
        ),
        "snodra.saga.dispatch.pending": (
            "Commands and events saga handlers recorded that the relay has not dispatched yet (and not given up on)",
            {(): 3},
        ),
        "snodra.deadlines.due": (
            "Scheduled deadlines past their due time",
            {(("name", "timeout"),): 1, (("name", "reminder"),): 0},
        ),
    }
    for name, (description, values) in gauges.items():
        metric = metrics[name]
        assert isinstance(metric.data, Gauge), name
        assert (metric.description, metric.unit) == (description, ""), name
        assert _values(metric) == values, name


def test_the_saga_gauges_appear_with_the_first_count() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    gauges = Gauges(handlers_in_flight=0, connected_hubs=0, sagas_active={"orders": 0})
    obs.observe_gauges(lambda: gauges)
    metrics = _collect(reader)
    assert "snodra.sagas.active" not in metrics, "nothing before the library's first count"
    assert "snodra.saga.dispatch.pending" not in metrics

    gauges = Gauges(handlers_in_flight=0, connected_hubs=0, sagas_counted=True, sagas_active={"orders": 0})
    metrics = _collect(reader)
    assert _values(metrics["snodra.sagas.active"]) == {(("type", "orders"),): 0}
    assert _values(metrics["snodra.saga.dispatch.pending"]) == {(): 0}
    assert "snodra.deadlines.due" not in metrics, "no deadline name counted yet"


def test_a_departed_segment_reads_zero_once_then_ends() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    lag: dict[str, int] = {"0": 5, "1": -1, "2": 3}
    obs.observe_gauges(
        lambda: Gauges(
            handlers_in_flight=0,
            connected_hubs=0,
            processors=(ProcessorGauges(processor="default", state="running", lag=dict(lag), dead_letters=0),),
        )
    )
    first = _values(_collect(reader)["snodra.processor.lag"])
    assert first == {(("processor", "default"), ("segment", "0")): 5, (("processor", "default"), ("segment", "2")): 3}

    lag = {"0": 4}
    second = _values(_collect(reader)["snodra.processor.lag"])
    assert second == {
        (("processor", "default"), ("segment", "0")): 4,
        (("processor", "default"), ("segment", "1")): 0,
        (("processor", "default"), ("segment", "2")): 0,
    }, "a segment that left reads 0 once"

    third = _values(_collect(reader)["snodra.processor.lag"])
    assert third == {(("processor", "default"), ("segment", "0")): 4}, "then its series ends"


def test_notices_are_counted_by_kind_and_type() -> None:
    reader = InMemoryMetricReader()
    obs = Observability(meter_provider=MeterProvider(metric_readers=[reader]))
    assert "snodra.hub.client.notices" not in _collect(reader), "no notice series before the first notice"

    obs.notice_received("deprecated", "orders.PlaceOrder")
    obs.notice_received("deprecated", "orders.PlaceOrder")
    obs.notice_received("incompatible", "orders.OrderPlaced")
    obs.notice_received("unknown", "orders.Later")

    metric = _collect(reader)["snodra.hub.client.notices"]
    assert isinstance(metric.data, Sum)
    assert metric.data.is_monotonic
    assert metric.description == (
        "Notices received from the hubs about a contract this instance uses, per kind (deprecated, incompatible, "
        "unknown) and type"
    )
    assert _values(metric) == {
        (("kind", "deprecated"), ("type", "orders.PlaceOrder")): 2,
        (("kind", "incompatible"), ("type", "orders.OrderPlaced")): 1,
        (("kind", "unknown"), ("type", "orders.Later")): 1,
    }
