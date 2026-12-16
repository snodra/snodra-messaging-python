"""Pause and resume: persisted in ``processor_control``, read at start and every poll, never leaving the subscription.

Check: L3-PAUSE.

See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Processor control", Pause and resume) and
https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-3-processors (Pause and resume).
"""

from __future__ import annotations

import asyncio
from dataclasses import replace

import grpc
import pytest
from eventhelpers import (
    OrderPlaced,
    ScriptedEventStore,
    ScriptedSubscription,
    assigned,
    delivery,
    no_subscription,
)
from fakehub import FakeHub
from helpers import SCALED, acknowledged, eventually, new_app, processors_of
from snodra import App, MemoryStore, NotRunHere
from snodra._hubpb import hub_pb2
from snodra._timings import Timings

NOW = 1_793_700_000_000


def _timings(**changes: object) -> Timings:
    values: dict[str, object] = {
        "event_handler_backoff": 0.01,
        "event_resubscribe_min": 0.01,
        "event_resubscribe_max": 0.02,
        "event_resubscribe_stable": 0.05,
        "processor_control_poll": 0.05,
        "dead_letter_sample": 0.05,
    }
    values.update(changes)
    return replace(SCALED, **values)  # type: ignore[arg-type]


async def _started(hub: FakeHub, app: App, events: ScriptedEventStore) -> ScriptedSubscription:
    await app.start()
    await asyncio.wait_for(events.subscribed.wait(), 1.0)
    sub = events.subscriptions[0]
    sub.queue.put_nowait(assigned("0"))
    await eventually(lambda: processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_RUNNING)
    return sub


async def test_a_pause_is_persisted_holds_the_records_and_keeps_the_subscription(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)
    calls: list[str] = []

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        calls.append(event.order_id)

    sub = await _started(hub, app, events)
    await processors_of(app).pause("default")
    doc = await store.control.get("default")
    assert (doc.paused, doc.paused_at_ms, doc.paused_by) == (True, NOW, "local")
    assert sub.pause_calls == 1
    assert sub.closes == 0, "a pause never leaves the subscription"
    assert processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_PAUSED

    # A record handed out before the pause took effect is handed back, not handled.
    sub.deliver(delivery(event_id="e-1", position="0"))
    await eventually(lambda: sub.redeliveries == [("0", "0")])
    assert calls == []
    assert sub.acks == []

    # Resume consumes again in place: the same subscription, no new one.
    await processors_of(app).resume("default")
    doc = await store.control.get("default")
    assert (doc.paused, doc.paused_at_ms, doc.paused_by) == (False, None, None)
    assert sub.resume_calls == 1
    assert len(events.subscriptions) == 1
    sub.deliver(delivery(event_id="e-1", position="0"))
    await eventually(lambda: sub.acks == [("0", "0")])
    assert calls == ["o-1"]


async def test_a_pause_written_by_another_instance_reaches_this_one_within_a_poll(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)
    calls = 0

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1

    sub = await _started(hub, app, events)
    await store.control.set_paused("default", True, "another-instance", NOW)
    await eventually(lambda: sub.pause_calls == 1)
    assert processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_PAUSED
    sub.deliver(delivery())
    await eventually(lambda: len(sub.redeliveries) == 1)
    assert calls == 0

    await store.control.set_paused("default", False, "another-instance", NOW)
    await eventually(lambda: sub.resume_calls == 1)
    sub.deliver(delivery())
    await eventually(lambda: len(sub.acks) == 1)
    assert calls == 1


async def test_an_instance_starts_paused_when_the_document_says_so(hub: FakeHub) -> None:
    store = MemoryStore()
    await store.control.set_paused("default", True, "operator", NOW)
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        raise AssertionError("paused")

    await app.start()
    await asyncio.wait_for(events.subscribed.wait(), 1.0)
    sub = events.subscriptions[0]
    assert sub.pause_calls == 1, "the subscription is paused before its first read (a segment assigned while paused is)"
    assert (await store.control.get("default")).paused_by == "operator", "starting reads, never rewrites, the document"
    sub.queue.put_nowait(assigned("0"))
    await eventually(lambda: processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_PAUSED)
    sub.deliver(delivery())
    await eventually(lambda: len(sub.redeliveries) == 1)
    assert sub.acks == []


async def test_a_pause_does_not_touch_the_reset_lock(hub: FakeHub) -> None:
    store = MemoryStore()
    await store.control.lock("default", "op-1", NOW + 60_000, NOW)
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    await app.start()
    await no_subscription(events)
    # Under the lock the processor does not join; a pause persists without touching the operation.
    assert events.subscriptions == []
    await processors_of(app).pause("default")
    state = await store.control.get("default")
    assert state.paused is True
    assert state.operation is not None
    assert state.operation.id == "op-1"
    await processors_of(app).resume("default")
    state = await store.control.get("default")
    assert state.operation is not None
    assert state.operation.id == "op-1"
    assert processors_of(app).statuses()[0].operation_id == "op-1"


async def test_a_processor_paused_locally_stops_and_resumes(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)
    calls: list[str] = []

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        calls.append(event.order_id)

    with pytest.raises(RuntimeError, match="started app"):
        await app.processor_control.pause("default")
    with pytest.raises(RuntimeError, match="started app"):
        await app.processor_control.resume("default")
    sub = await _started(hub, app, events)
    s = await acknowledged(hub)

    await app.processor_control.pause("default")
    await app.processor_control.pause("default")  # idempotent
    doc = await store.control.get("default")
    assert (doc.paused, doc.paused_at_ms, doc.paused_by) == (True, NOW, "local")
    assert sub.pause_calls == 1
    assert sub.closes == 0, "a pause never leaves the subscription"
    assert processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_PAUSED
    sub.deliver(delivery(event_id="e-1", position="0"))
    await eventually(lambda: sub.redeliveries == [("0", "0")])
    assert calls == []

    # A hub that goes and comes back does not undo the pause.
    await s.close(grpc.StatusCode.UNAVAILABLE, "the hub restarts")
    await acknowledged(hub)
    await asyncio.sleep(0.15)  # a few control polls
    assert processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_PAUSED
    assert (await store.control.get("default")).paused_by == "local"

    await app.processor_control.resume("default")
    await app.processor_control.resume("default")  # idempotent
    doc = await store.control.get("default")
    assert (doc.paused, doc.paused_by) == (False, None)
    assert sub.resume_calls == 1
    assert processors_of(app).statuses()[0].state == hub_pb2.PROCESSOR_RUNNING
    sub.deliver(delivery(event_id="e-1", position="0"))
    await eventually(lambda: sub.acks == [("0", "0")])
    assert calls == ["o-1"]

    with pytest.raises(NotRunHere, match="audit"):
        await app.processor_control.pause("audit")
    with pytest.raises(NotRunHere, match="audit"):
        await app.processor_control.resume("audit")
    assert isinstance(NotRunHere("x"), ValueError)
    await app.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.processor_control.pause("default")


async def test_a_pause_from_code_and_one_from_the_hub_follow_the_last_writer(hub: FakeHub) -> None:
    store = MemoryStore()
    events = ScriptedEventStore()
    app = new_app(hub, store=store, event_store=events, outbox_enabled=False, _timings=_timings(), _clock=lambda: NOW)

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    await _started(hub, app, events)
    s = await acknowledged(hub)

    async def hub_says(action: str, control_id: str) -> None:
        request = hub_pb2.ControlRequest(control_id=control_id, processor="default", **{action: {}})
        await s.send(hub_pb2.ServerMessage(control=request))
        reply = await s.recv_control_reply()
        assert (reply.control_id, reply.WhichOneof("result")) == (control_id, "ok")

    async def state() -> tuple[bool, str | None, int]:
        doc = await store.control.get("default")
        return doc.paused, doc.paused_by, processors_of(app).statuses()[0].state

    # The hub pauses, the code resumes.
    await hub_says("pause", "p-1")
    assert await state() == (True, "p-1", hub_pb2.PROCESSOR_PAUSED)
    await app.processor_control.resume("default")
    assert await state() == (False, None, hub_pb2.PROCESSOR_RUNNING)

    # The code pauses, the hub resumes, and pauses again.
    await app.processor_control.pause("default")
    assert await state() == (True, "local", hub_pb2.PROCESSOR_PAUSED)
    await hub_says("resume", "r-1")
    assert await state() == (False, None, hub_pb2.PROCESSOR_RUNNING)
    await hub_says("pause", "p-2")
    await app.processor_control.pause("default")
    assert await state() == (True, "local", hub_pb2.PROCESSOR_PAUSED), "the last writer is the author"
    await asyncio.sleep(0.15)  # a few control polls change nothing
    assert await state() == (True, "local", hub_pb2.PROCESSOR_PAUSED)
