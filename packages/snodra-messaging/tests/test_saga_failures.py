"""The parked saga events (``saga_failures``): listed, retried (applied once), retried all and discarded from code.

See https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-4-sagas.
"""

from __future__ import annotations

import asyncio
from collections.abc import Iterator
from dataclasses import dataclass, replace

import pytest
from fakehub import FakeHub
from helpers import SCALED, new_app
from snodra import (
    App,
    ConfigurationError,
    MemoryEventStore,
    MemoryStore,
    NotRunHere,
    SagaFailureDocument,
    SagaFailures,
    message_type,
    saga_event,
    saga_start,
)
from snodra._timings import Timings
from telemetryhelpers import TelemetryRecorder

NOW = 1_793_700_000_000
ORDER = "sf.OrderSaga"
AUDIT = "sf.AuditSaga"

FAIL_ORDER: set[str] = set()
"""The order ids the order saga's handlers fail on."""
FAIL_AUDIT: set[str] = set()
"""The order ids the audit saga's handler fails on."""
BLOCK: set[str] = set()
"""The order ids the order saga's handlers wait on until cancelled."""
SLOW: list[float] = [0.0]
"""How long the order saga's start handler sleeps (to make two retries overlap)."""


@pytest.fixture(autouse=True)
def _clear() -> Iterator[None]:
    yield
    FAIL_ORDER.clear()
    FAIL_AUDIT.clear()
    BLOCK.clear()
    SLOW[0] = 0.0


@message_type("sf.Placed")
@dataclass(frozen=True)
class Placed:
    order_id: str


@message_type("sf.Shipped")
@dataclass(frozen=True)
class Shipped:
    order_id: str


@message_type("sf.Paid")
@dataclass(frozen=True)
class Paid:
    order_id: str


async def _maybe_fail(order_id: str) -> None:
    if SLOW[0]:
        await asyncio.sleep(SLOW[0])
    if order_id in BLOCK:
        await asyncio.Event().wait()
    if order_id in FAIL_ORDER:
        raise RuntimeError(f"cannot take {order_id}")


class OrderSaga:
    """Starts on two event types, each with its own start handler."""

    order_id: str = ""
    placed: int = 0
    shipped: int = 0
    paid: int = 0

    @saga_start("order_id")
    async def on_placed(self, event: Placed) -> None:
        await _maybe_fail(event.order_id)
        self.order_id = event.order_id
        self.placed += 1

    @saga_start("order_id")
    async def on_shipped(self, event: Shipped) -> None:
        await _maybe_fail(event.order_id)
        self.order_id = event.order_id
        self.shipped += 1

    @saga_event("order_id")
    async def on_paid(self, event: Paid) -> None:
        self.paid += 1


class AuditSaga:
    order_id: str = ""

    @saga_start("order_id")
    async def on_placed(self, event: Placed) -> None:
        if event.order_id in FAIL_AUDIT:
            raise RuntimeError(f"cannot audit {event.order_id}")
        self.order_id = event.order_id


def _timings() -> Timings:
    return replace(SCALED, saga_stage_initial_backoff=0.001, saga_stage_max_backoff=0.002)


async def _app(
    hub: FakeHub,
    store: MemoryStore | None = None,
    *,
    clock: list[int] | None = None,
    telemetry: TelemetryRecorder | None = None,
    audit: bool = False,
    instance: str = "i-1",
) -> App:
    """A started app whose sagas apply events from :meth:`App.accept_external` (no event processor)."""
    now = [NOW] if clock is None else clock
    app = new_app(
        hub,
        store=MemoryStore() if store is None else store,
        event_store=MemoryEventStore(),
        outbox_enabled=False,
        consumer_enabled=False,
        telemetry=telemetry,
        instance_id=instance,
        _timings=_timings(),
        _clock=lambda: now[0],
    )
    app.saga(ORDER)(OrderSaga)
    if audit:
        app.saga(AUDIT)(AuditSaga)
    await app.start()
    return app


def _store(app: App) -> MemoryStore:
    store = app._store
    assert isinstance(store, MemoryStore)
    return store


async def _live(app: App, order_id: str, saga_type: str = ORDER) -> list[str]:
    return [doc.state for doc in await _store(app).sagas.sagas.find_live(saga_type, "order_id", order_id)]


async def _park(app: App, event: object, delivery: str) -> str:
    """Applies ``event`` (delivery ``delivery``) with a failing handler; the parked event's id."""
    await app.accept_external("test", delivery, event)
    return f"{ORDER}:test:{delivery}"


async def test_a_parked_event_is_listed_by_type(hub: FakeHub) -> None:
    clock = [NOW]
    app = await _app(hub, clock=clock, audit=True)
    FAIL_ORDER.update({"o-1", "o-2"})
    FAIL_AUDIT.add("o-1")
    await app.accept_external("test", "d-1", Placed("o-1"))
    clock[0] += 10
    await app.accept_external("test", "d-2", Placed("o-2"))
    failures = app.saga_failures
    assert isinstance(failures, SagaFailures)
    assert app.saga_failures is failures

    orders = await failures.list(ORDER)
    assert [failure.id for failure in orders] == [f"{ORDER}:test:d-1", f"{ORDER}:test:d-2"], "the longest waiting first"
    first = orders[0]
    assert isinstance(first, SagaFailureDocument)
    assert (first.saga_type, first.event_id, first.event_type) == (ORDER, "test:d-1", "sf.Placed")
    assert "cannot take o-1" in first.error
    assert first.attempts == 2
    assert [failure.id for failure in await failures.list(AUDIT)] == [f"{AUDIT}:test:d-1"]
    assert [failure.id for failure in await failures.list()] == [
        f"{AUDIT}:test:d-1",
        f"{ORDER}:test:d-1",
        f"{ORDER}:test:d-2",
    ]
    assert await failures.list("sf.Nobody") == []


async def test_a_retry_applies_the_event_and_deletes_the_failure(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app = await _app(hub, telemetry=rec)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    assert rec.saga_events == [(ORDER, "parked")]
    assert await _live(app, "o-1") == []

    FAIL_ORDER.clear()
    assert await app.saga_failures.retry(failure_id) is True
    assert await app.saga_failures.list() == []
    (state,) = await _live(app, "o-1")
    assert '"placed":1' in state
    assert await _store(app).sagas.markers.exists(f"saga:{ORDER}:test:d-1")
    # A re-apply counts as a delivery does.
    assert rec.sagas_started == [ORDER]
    assert rec.saga_events == [(ORDER, "parked"), (ORDER, "handled")]
    # Gone: false, and nothing applied twice.
    assert await app.saga_failures.retry(failure_id) is False
    assert await app.saga_failures.retry("sf.OrderSaga:unknown") is False
    assert len(await _live(app, "o-1")) == 1

    # A parked event of a saga type this instance does not run is a caller error, and is left as it was.
    foreign = SagaFailureDocument(
        id="sf.Other:e-9",
        saga_type="sf.Other",
        event_id="e-9",
        event_type="sf.Placed",
        payload='{"orderId":"o-9"}',
        headers={"correlationId": "c-9"},
        error="RuntimeError: boom",
        attempts=2,
        first_failed_at_ms=NOW,
        last_failed_at_ms=NOW,
    )
    await _store(app).sagas.failures.save(foreign)
    with pytest.raises(NotRunHere, match=r"sf\.Other"):
        await app.saga_failures.retry(foreign.id)
    assert await _store(app).sagas.failures.find(foreign.id) == foreign


async def test_a_retry_that_fails_again_keeps_one_failure(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    clock = [NOW]
    app = await _app(hub, clock=clock, telemetry=rec)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    (before,) = await app.saga_failures.list()
    clock[0] += 1_000
    assert await app.saga_failures.retry(failure_id) is False
    (after,) = await app.saga_failures.list()
    assert after.id == failure_id
    assert after.attempts == before.attempts + 2
    assert after.first_failed_at_ms == NOW
    assert after.last_failed_at_ms == NOW + 1_000
    assert "cannot take o-1" in after.error
    assert rec.saga_events == [(ORDER, "parked")], "failing again is not parked a second time"
    assert await _live(app, "o-1") == []


async def test_retry_all_answers_how_many_were_applied(hub: FakeHub) -> None:
    clock = [NOW]
    app = await _app(hub, clock=clock)
    FAIL_ORDER.update({"o-1", "o-2", "o-3"})
    for n in (1, 2, 3):
        await _park(app, Placed(f"o-{n}"), f"d-{n}")
        clock[0] += 1
    FAIL_ORDER.discard("o-1")
    FAIL_ORDER.discard("o-3")
    assert await app.saga_failures.retry_all(ORDER) == 2
    assert [failure.id for failure in await app.saga_failures.list()] == [f"{ORDER}:test:d-2"]
    assert len(await _live(app, "o-1")) == 1
    assert len(await _live(app, "o-3")) == 1

    # A saga type this instance does not run: refused when it has parked events (none touched), 0 when it has none.
    foreign = replace((await app.saga_failures.list())[0], id="sf.Other:x", saga_type="sf.Other")
    await _store(app).sagas.failures.save(foreign)
    with pytest.raises(NotRunHere, match=r"sf\.Other"):
        await app.saga_failures.retry_all("sf.Other")
    assert await _store(app).sagas.failures.find(foreign.id) == foreign
    assert await app.saga_failures.retry_all("sf.Nobody") == 0


async def test_discard_deletes_the_failure(hub: FakeHub) -> None:
    app = await _app(hub)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    assert await app.saga_failures.discard(failure_id) is True
    assert await app.saga_failures.list() == []
    assert await app.saga_failures.discard(failure_id) is False
    assert await app.saga_failures.retry(failure_id) is False
    # The marker stays: the event is not applied by a redelivery either.
    assert await _store(app).sagas.markers.exists(f"saga:{ORDER}:test:d-1")
    assert await _live(app, "o-1") == []


async def test_a_reapply_that_matches_no_instance_deletes_the_failure_and_answers_true(hub: FakeHub) -> None:
    rec = TelemetryRecorder()
    app = await _app(hub, telemetry=rec)
    failure = SagaFailureDocument(
        id=f"{ORDER}:e-paid",
        saga_type=ORDER,
        event_id="e-paid",
        event_type="sf.Paid",
        payload='{"orderId":"nobody"}',
        headers={"correlationId": "c-1"},
        error="RuntimeError: boom",
        attempts=2,
        first_failed_at_ms=NOW,
        last_failed_at_ms=NOW,
    )
    await _store(app).sagas.failures.save(failure)
    assert await app.saga_failures.retry(failure.id) is True
    assert await app.saga_failures.list() == []
    assert await _live(app, "nobody") == []
    assert rec.saga_events == [(ORDER, "no_match")]


async def test_a_retry_of_a_saga_that_starts_on_two_event_types_runs_the_events_own_start(hub: FakeHub) -> None:
    app = await _app(hub)
    FAIL_ORDER.add("o-1")
    await app.accept_external("test", "d-1", Shipped("o-1"))
    (parked,) = await app.saga_failures.list()
    assert parked.event_type == "sf.Shipped"
    FAIL_ORDER.clear()
    assert await app.saga_failures.retry(parked.id) is True
    (state,) = await _live(app, "o-1")
    assert '"shipped":1' in state
    assert '"placed":0' in state


async def test_two_retries_of_one_failure_apply_it_once(hub: FakeHub) -> None:
    app = await _app(hub)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    FAIL_ORDER.clear()
    SLOW[0] = 0.02
    answers = await asyncio.gather(*(app.saga_failures.retry(failure_id) for _ in range(4)))
    assert sorted(answers) == [False, False, False, True]
    assert len(await _live(app, "o-1")) == 1


async def test_two_instances_retrying_one_failure_apply_it_once(hub: FakeHub) -> None:
    store = MemoryStore()
    first = await _app(hub, store)
    second = await _app(hub, store, instance="i-2")
    FAIL_ORDER.add("o-1")
    failure_id = await _park(first, Placed("o-1"), "d-1")
    FAIL_ORDER.clear()
    SLOW[0] = 0.02
    answers = await asyncio.gather(first.saga_failures.retry(failure_id), second.saga_failures.retry(failure_id))
    assert sorted(answers) == [False, True]
    assert len(await _live(first, "o-1")) == 1
    assert await store.sagas.failures.list() == []


async def test_the_shutdown_ends_a_saga_retry_and_records_nothing(hub: FakeHub) -> None:
    app = await _app(hub)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    (before,) = await app.saga_failures.list()
    FAIL_ORDER.clear()
    BLOCK.add("o-1")
    retry = asyncio.create_task(app.saga_failures.retry(failure_id))
    await asyncio.sleep(0.05)
    await app.shutdown(timeout=2.0)
    with pytest.raises(RuntimeError, match="shut down"):
        await retry
    assert await _store(app).sagas.failures.list() == [before], "the parked event is left as it was"
    assert await _live(app, "o-1") == []


async def test_a_failure_that_cannot_be_recorded_again_in_time_is_left_as_it_was(
    hub: FakeHub, monkeypatch: pytest.MonkeyPatch
) -> None:
    app = await _app(hub)
    FAIL_ORDER.add("o-1")
    failure_id = await _park(app, Placed("o-1"), "d-1")
    (before,) = await app.saga_failures.list()
    failures = _store(app).sagas.failures

    async def stuck(*args: object, **kwargs: object) -> bool:
        await asyncio.Event().wait()
        return True

    monkeypatch.setattr("snodra._saga_runtime.STORE_BOUND", 0.05)
    monkeypatch.setattr(failures, "failed_again", stuck)
    assert await app.saga_failures.retry(failure_id) is False
    monkeypatch.undo()
    assert await app.saga_failures.list() == [before], "the bound rolled the write back"


async def test_a_call_needs_a_started_app_with_a_message_store(hub: FakeHub) -> None:
    app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False)
    app.saga(ORDER)(OrderSaga)
    with pytest.raises(RuntimeError, match="started app"):
        await app.saga_failures.list()
    with pytest.raises(RuntimeError, match="started app"):
        await app.saga_failures.retry("x")
    with pytest.raises(RuntimeError, match="started app"):
        await app.saga_failures.retry_all("sf.Other")
    with pytest.raises(RuntimeError, match="started app"):
        await app.saga_failures.discard("x")
    bare = new_app(hub)
    await bare.start()
    for call in (
        bare.saga_failures.list(),
        bare.saga_failures.retry("x"),
        bare.saga_failures.retry_all(ORDER),
        bare.saga_failures.discard("x"),
    ):
        with pytest.raises(ConfigurationError, match="message store"):
            await call
