"""The dead-letter admin: list, retry, retry all and discard, and the retry's transaction.

Check: L3-DEAD-LETTERS (collection).

See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Processor control", Dead letters) and
https://snodra.damoreira.com/docs/library-authors/writing-a-library/#level-3-processors (Dead letters).
"""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable

import pytest
from eventhelpers import OrderPlaced, ScriptedEventStore, dead_letter
from fakehub import FakeHub
from helpers import acknowledged, eventually, new_app
from snodra import (
    App,
    Capability,
    DeadLetterError,
    DeadLetterReason,
    DeadLetters,
    DeadLettersNotKept,
    MemoryEventStore,
    MemoryStore,
    NotRunHere,
    RetryAllOutcome,
    RetryOutcome,
)
from snodra._events import processor_marker
from snodra._eventstore import ProcessedMarker
from snodra._hubpb import hub_pb2
from telemetryhelpers import TelemetryRecorder

CLOCK = 1_793_700_000_000


def _admin(app: App, store: MemoryStore, *, processors: tuple[str, ...] = ("default", "mail")) -> DeadLetters:
    store.use_clock(lambda: CLOCK)
    return DeadLetters("collection", store, app._events, app._codec, set(processors), lambda: CLOCK)


async def _app_with(handlers: Callable[[App], None]) -> App:
    """An app, not started, whose event handlers are the ones ``handlers`` registers."""
    hub = await FakeHub.start()
    try:
        app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore())
        handlers(app)
        return app
    finally:
        await hub.stop()


async def test_a_retry_runs_stage_one_and_deletes_the_letter_with_the_marker() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    seen: list[str] = []
    calls = 0

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1
        seen.append(event.order_id)

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("3")
    await store.dead_letters.park(letter)
    outcome = await admin.retry(letter.id)
    assert (outcome.result, outcome.detail) == ("Retried", "")
    assert calls == 1
    assert seen == ["o-1"]
    assert await store.dead_letters.get(letter.id) is None
    assert await store.processed.exists("processor:default:e-3") is True
    assert await store.outbox.pending() == 0


async def test_a_retry_of_a_letter_whose_marker_exists_is_a_duplicate() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    calls = 0

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("4")
    await store.dead_letters.park(letter)
    async with store.transaction():
        assert await store.processed.record(
            ProcessedMarker(
                id=processor_marker("default", "e-4"),
                type_name="orders.OrderPlaced",
                processed_at_ms=CLOCK,
                processor="default",
                source=letter.source,
                segment=letter.segment,
                position=letter.position,
            )
        )
    outcome = await admin.retry(letter.id)
    assert outcome.result == "Duplicate"
    assert calls == 0
    assert await store.dead_letters.get(letter.id) is None


async def test_a_failed_retry_keeps_the_letter_and_counts_the_attempt() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    calls = 0

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1
        raise RuntimeError("still down")

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("5", attempts=2)
    await store.dead_letters.park(letter)
    outcome = await admin.retry(letter.id)
    assert (outcome.result, outcome.detail) == ("Failed", "still down")
    assert calls == 1
    kept = await store.dead_letters.get(letter.id)
    assert kept is not None
    assert (kept.attempts, kept.reason, kept.blocked_by) == (3, DeadLetterReason.HANDLER_FAILED, None)
    assert kept.error == DeadLetterError.new("RuntimeError", "still down")
    assert kept.last_attempt_at_ms == CLOCK
    assert await store.processed.exists("processor:default:e-5") is False, "the marker rolled back with the handler"


async def test_a_letter_whose_payload_does_not_fit_its_handler_fails_its_retry() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        raise AssertionError("the handler must not run")

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("6", payload=b'{"orderId":42}')
    await store.dead_letters.park(letter)
    outcome = await admin.retry(letter.id)
    assert outcome.result == "Failed"
    assert (await store.dead_letters.get(letter.id)) is not None


async def test_retry_results_blocked_not_retriable_and_not_found() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    admin = _admin(hubless, store, processors=("default",))
    head = dead_letter("1")
    follower = dead_letter("2", attempts=0)
    invalid = dead_letter("3", reason=DeadLetterReason.INVALID, event_type=None, key=None)
    for letter in (head, follower, invalid):
        await store.dead_letters.park(letter)
    blocked = await admin.retry(follower.id)
    assert (blocked.result, blocked.detail) == ("Blocked", head.id)
    not_retriable = await admin.retry(invalid.id)
    assert not_retriable.result == "NotRetriable"
    assert await store.dead_letters.get(invalid.id) == invalid, "an INVALID letter stays"
    assert (await admin.retry("default:snodra.events:0:99")).result == "NotFound"
    # A letter of a processor that does not run here is refused.
    other = dead_letter("7", processor="audit")
    await store.dead_letters.park(other)
    with pytest.raises(NotRunHere, match="does not run"):
        await admin.retry(other.id)


async def test_a_letter_with_no_handler_anymore_fails_its_retry() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("8", event_type="orders.Gone")
    await store.dead_letters.park(letter)
    outcome = await admin.retry(letter.id)
    assert outcome.result == "Failed"
    assert "no handler for orders.Gone" in outcome.detail
    kept = await store.dead_letters.get(letter.id)
    assert kept is not None
    assert kept.error.type_name == "NoHandler"


async def test_retry_all_goes_per_key_in_position_order_and_stops_a_key_at_its_first_failure() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    calls: list[str] = []

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        calls.append(event.order_id)
        if event.order_id == "o-bad":
            raise RuntimeError("bad")

    admin = _admin(hubless, store, processors=("default",))
    base = CLOCK - 10_000
    letters = [
        dead_letter("1", key="k1", event_id="e-1", payload=b'{"orderId":"o-1"}', parked_at_ms=base + 1),
        dead_letter("2", key="k1", event_id="e-2", payload=b'{"orderId":"o-bad"}', parked_at_ms=base + 2),
        dead_letter("3", key="k1", event_id="e-3", payload=b'{"orderId":"o-3"}', parked_at_ms=base + 3),
        dead_letter("4", key="k2", event_id="e-4", payload=b'{"orderId":"o-4"}', parked_at_ms=base + 4),
        dead_letter("5", key=None, event_id="e-5", payload=b'{"orderId":"o-5"}', parked_at_ms=base + 5),
        dead_letter("6", reason=DeadLetterReason.INVALID, key=None, event_id="e-6", event_type=None),
        dead_letter("7", key="k3", event_id="e-7", payload=b'{"orderId":"o-7"}', parked_at_ms=base + 6),
    ]
    for letter in letters:
        await store.dead_letters.park(letter)
    outcome: RetryAllOutcome = await admin.retry_all("default")
    # k1: 1 retried, 2 failed (the key stops), 3 blocked; k2 retried; no key: 5 retried; INVALID skipped; k3 retried.
    assert (outcome.retried, outcome.failed, outcome.blocked, outcome.skipped) == (4, 1, 1, 1)
    assert calls == ["o-1", "o-bad", "o-4", "o-7", "o-5"]
    left = {letter.id: letter.reason for letter in await store.dead_letters.list("default", 100)}
    assert left == {
        letters[1].id: DeadLetterReason.HANDLER_FAILED,
        letters[2].id: DeadLetterReason.HANDLER_FAILED,
        letters[5].id: DeadLetterReason.INVALID,
    }
    assert (await store.dead_letters.get(letters[1].id)).attempts == 2  # type: ignore[union-attr]


async def test_discarding_a_head_unblocks_the_next_letter_of_its_key() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    admin = _admin(hubless, store, processors=("default",))
    head = dead_letter("1")
    follower = dead_letter("2")
    await store.dead_letters.park(head)
    await store.dead_letters.park(follower)
    assert (await admin.retry(follower.id)).result == "Blocked"
    assert await admin.discard(head.id) is True
    assert await admin.discard(head.id) is False
    assert (await admin.retry(follower.id)).result == "Retried"


async def test_list_count_and_a_limit_out_of_range() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    admin = _admin(hubless, store, processors=("default",))
    for position in ("3", "1", "2"):
        await store.dead_letters.park(dead_letter(position, key=None))
    assert [row.position for row in await admin.list("default", 2)] == ["1", "2"]
    assert await admin.count("default") == 3
    with pytest.raises(ValueError, match="limit must be at least 1"):
        await admin.list("default", 0)
    with pytest.raises(NotRunHere, match="does not run"):
        await admin.list("audit")


async def test_outside_collection_every_admin_call_names_the_mode() -> None:
    hubless = await _app_with(lambda app: None)
    for mode in ("event-store", "log"):
        admin = DeadLetters(mode, None, hubless._events, hubless._codec, {"default"}, lambda: CLOCK)
        with pytest.raises(DeadLettersNotKept, match=mode):
            await admin.list("default")
        with pytest.raises(DeadLettersNotKept, match=mode):
            await admin.count("default")
        with pytest.raises(DeadLettersNotKept, match=mode):
            await admin.retry("x")
        with pytest.raises(DeadLettersNotKept, match=mode):
            await admin.retry_all("default")
        with pytest.raises(DeadLettersNotKept, match=mode):
            await admin.discard("x")


async def test_a_retry_whose_letter_vanishes_meanwhile_commits_nothing() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    deleted = False
    calls = 0

    @hubless.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls, deleted
        calls += 1
        if not deleted:
            deleted = True
            await store.dead_letters.delete(letter.id)
        # The retry's transaction then finds the letter gone and rolls the handling back.

    admin = _admin(hubless, store, processors=("default",))
    letter = dead_letter("9")
    await store.dead_letters.park(letter)
    outcome = await admin.retry(letter.id)
    assert (outcome.result, calls) == ("NotFound", 1)
    assert await store.processed.exists("processor:default:e-9") is False
    assert await store.dead_letters.get(letter.id) is None


async def test_a_replay_letter_skips_the_handlers_marked_for_no_replay() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    calls: list[str] = []

    @hubless.event_handler
    async def every_time(event: OrderPlaced) -> None:
        calls.append("every")

    @hubless.event_handler(replay=False)
    async def once(event: OrderPlaced) -> None:
        calls.append("once")

    admin = _admin(hubless, store, processors=("default",))
    replay_letter = dead_letter("1", replay=True)
    await store.dead_letters.park(replay_letter)
    assert (await admin.retry(replay_letter.id)).result == "Retried"
    assert calls == ["every"], "a replayed letter runs only its replayable handlers"
    assert await store.processed.exists("processor:default:e-1") is True

    calls.clear()
    live_letter = dead_letter("2", event_id="e-2", replay=False)
    await store.dead_letters.park(live_letter)
    assert (await admin.retry(live_letter.id)).result == "Retried"
    assert calls == ["every", "once"], "a letter parked outside a replay runs every handler"


async def test_get_refuses_a_letter_of_a_processor_that_does_not_run_here() -> None:
    hubless = await _app_with(lambda app: None)
    store = MemoryStore()
    admin = _admin(hubless, store, processors=("default", "mail"))
    asked = dead_letter("1", processor="default")
    other = dead_letter("2", processor="audit")
    await store.dead_letters.park(asked)
    await store.dead_letters.park(other)
    assert await admin.get(asked.id) is not None
    with pytest.raises(NotRunHere, match="does not run"):
        await admin.get(other.id)


# ---- the app's own administration (app.dead_letters) -----------------------------------------


async def _started_app(hub: FakeHub, store: MemoryStore, handler: Callable[[OrderPlaced], Awaitable[None]]) -> App:
    """A started app on ``store``: its ``default`` processor runs ``handler``, its ``mail`` processor a no-op."""
    app = new_app(hub, store=store, event_store=MemoryEventStore(), outbox_enabled=False, _clock=lambda: CLOCK)
    app.event_handler(handler)

    @app.event_handler(processing_group="mail")
    async def mail(event: OrderPlaced) -> None:
        pass

    await app.start()
    return app


async def test_the_app_exposes_its_dead_letters(hub: FakeHub) -> None:
    store = MemoryStore()
    seen: list[str] = []

    async def on_placed(event: OrderPlaced) -> None:
        seen.append(event.order_id)

    app = await _started_app(hub, store, on_placed)
    admin = app.dead_letters
    assert isinstance(admin, DeadLetters)
    assert app.dead_letters is admin, "one administration per app"
    letter = dead_letter("1", key=None)
    await store.dead_letters.park(letter)
    assert await admin.get(letter.id) == letter
    assert await admin.count("default") == 1
    assert [row.id for row in await admin.list("default")] == [letter.id]
    outcome = await admin.retry(letter.id)
    assert outcome == RetryOutcome("Retried")
    assert seen == ["o-1"]
    assert await admin.get(letter.id) is None
    assert await store.processed.exists("processor:default:e-1")
    assert await admin.retry(letter.id) == RetryOutcome("NotFound")

    other = dead_letter("2", key=None)
    await store.dead_letters.park(other)
    assert await admin.discard(other.id) is True
    assert await admin.discard(other.id) is False
    assert await admin.retry_all("default") == RetryAllOutcome(0, 0, 0, 0)


async def test_list_without_a_processor_covers_every_processor(hub: FakeHub) -> None:
    store = MemoryStore()

    async def on_placed(event: OrderPlaced) -> None:
        pass

    app = await _started_app(hub, store, on_placed)
    base = CLOCK - 10_000
    letters = [
        dead_letter("1", processor="mail", key=None, parked_at_ms=base + 3),
        dead_letter("2", processor="default", key=None, parked_at_ms=base + 1),
        dead_letter("3", processor="audit", key=None, parked_at_ms=base + 2),
        dead_letter("4", processor="default", key=None, parked_at_ms=base + 2),
    ]
    for letter in letters:
        await store.dead_letters.park(letter)
    admin = app.dead_letters
    # Oldest parked first, then by id, over every processor (one this instance does not run included).
    expected = [letters[1].id, letters[2].id, letters[3].id, letters[0].id]
    assert [row.id for row in await admin.list()] == expected
    assert [row.id for row in await admin.list(limit=2)] == expected[:2]
    assert [row.id for row in await admin.list(None, 200)] == expected, "no upper bound locally"
    assert [row.id for row in await admin.list("default")] == [letters[1].id, letters[3].id]
    assert await admin.count() == 4
    assert await admin.count("mail") == 1
    for limit in (0, -1):
        with pytest.raises(ValueError, match="limit must be at least 1") as refused:
            await admin.list(limit=limit)
        assert not isinstance(refused.value, NotRunHere)
    # A processor this instance does not run is a caller error, not a store failure.
    with pytest.raises(NotRunHere, match="audit"):
        await admin.list("audit")
    with pytest.raises(NotRunHere, match="audit"):
        await admin.count("audit")
    with pytest.raises(NotRunHere, match="audit"):
        await admin.get(letters[2].id)
    with pytest.raises(NotRunHere, match="audit"):
        await admin.retry(letters[2].id)
    with pytest.raises(NotRunHere, match="audit"):
        await admin.retry_all("audit")
    with pytest.raises(NotRunHere, match="audit"):
        await admin.discard(letters[2].id)
    assert isinstance(NotRunHere("x"), ValueError)
    assert await store.dead_letters.get(letters[2].id) == letters[2], "a refused call changes nothing"


async def test_a_retry_behind_an_earlier_letter_is_blocked(hub: FakeHub) -> None:
    store = MemoryStore()
    calls = 0

    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1

    app = await _started_app(hub, store, on_placed)
    head = dead_letter("1", key="k1", event_id="e-1")
    follower = dead_letter("2", key="k1", event_id="e-2", attempts=3)
    await store.dead_letters.park(head)
    await store.dead_letters.park(follower)
    outcome = await app.dead_letters.retry(follower.id)
    assert outcome == RetryOutcome("Blocked", head.id), "the detail is the head's id"
    assert calls == 0
    assert await store.dead_letters.get(follower.id) == follower, "nothing changed"
    assert await store.dead_letters.get(head.id) == head
    assert await store.processed.exists("processor:default:e-2") is False
    # Once the head is retried, the follower goes.
    assert (await app.dead_letters.retry(head.id)).result == "Retried"
    assert (await app.dead_letters.retry(follower.id)).result == "Retried"
    assert calls == 2


async def test_every_call_fails_outside_collection_mode(hub: FakeHub) -> None:
    log_app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore(), dead_letter_mode="log")

    @log_app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    await log_app.start()
    events = ScriptedEventStore()
    events.capabilities = frozenset({Capability.REPLAY, Capability.NATIVE_DEAD_LETTER})
    store_app = new_app(hub, store=MemoryStore(), event_store=events, dead_letter_mode="event-store")
    store_app.event_handler(on_placed)
    await store_app.start()
    no_store = new_app(hub)
    await no_store.start()
    for app, says in ((log_app, "mode log"), (store_app, "mode event-store"), (no_store, "message store")):
        admin = app.dead_letters
        calls: list[Awaitable[object]] = [
            admin.list(),
            admin.list("default", 10),
            admin.get("default:snodra.events:0:1"),
            admin.count(),
            admin.count("default"),
            admin.retry("default:snodra.events:0:1"),
            admin.retry_all("default"),
            admin.discard("default:snodra.events:0:1"),
        ]
        for call in calls:
            with pytest.raises(DeadLettersNotKept, match=says):
                await call
    assert not issubclass(DeadLettersNotKept, ValueError), "not a caller's bad argument"


async def test_a_call_before_start_or_after_shutdown_is_refused(hub: FakeHub) -> None:
    app = new_app(hub, store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False)

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    before: list[Awaitable[object]] = [
        app.dead_letters.retry("default:snodra.events:0:1"),
        app.dead_letters.list(),
        app.dead_letters.list("default"),
        app.dead_letters.list(limit=0),
        app.dead_letters.get("default:snodra.events:0:1"),
        app.dead_letters.count("default"),
        app.dead_letters.retry_all("default"),
        app.dead_letters.discard("default:snodra.events:0:1"),
    ]
    for call in before:
        # Not NotRunHere and not the limit's ValueError: the app has not started.
        with pytest.raises(RuntimeError, match="started app"):
            await call
    await app.start()
    assert await app.dead_letters.list() == []
    await app.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.dead_letters.list()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.dead_letters.retry_all("default")


async def test_a_call_is_refused_from_the_moment_the_shutdown_begins(hub: FakeHub) -> None:
    store = MemoryStore()

    async def on_placed(event: OrderPlaced) -> None:
        pass

    app = await _started_app(hub, store, on_placed)
    await acknowledged(hub)
    stopping = asyncio.create_task(app.shutdown(timeout=2.0))
    await asyncio.sleep(0)  # the shutdown begins: it leaves the hub before it stops the event tasks
    assert not stopping.done()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.dead_letters.list()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.saga_failures.list()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.processor_control.pause("default")
    await stopping


async def test_a_local_retry_racing_the_hubs_retry_applies_the_letter_once(hub: FakeHub) -> None:
    store = MemoryStore()
    entered = asyncio.Event()
    release = asyncio.Event()
    calls = 0

    async def on_placed(event: OrderPlaced) -> None:
        nonlocal calls
        calls += 1
        entered.set()
        await release.wait()

    app = await _started_app(hub, store, on_placed)
    s = await acknowledged(hub)
    letter = dead_letter("1", key=None)
    await store.dead_letters.park(letter)
    local = asyncio.create_task(app.dead_letters.retry(letter.id))
    await asyncio.wait_for(entered.wait(), 1.0)
    await s.send(
        hub_pb2.ServerMessage(
            control=hub_pb2.ControlRequest(
                control_id="r-1", processor="default", dead_letter_retry=hub_pb2.DeadLetterRetry(letter_id=letter.id)
            )
        )
    )
    await asyncio.sleep(0.1)  # the hub's retry waits for the letter
    release.set()
    assert (await local).result == "Retried"
    reply = await s.recv_control_reply(within=3.0)
    assert (reply.control_id, reply.retry.result) == ("r-1", "NotFound"), "the hub found the letter retried"
    assert calls == 1
    letter_after = await store.dead_letters.get(letter.id)
    assert letter_after is None


async def test_the_hubs_action_on_a_letter_held_locally_is_locked(hub: FakeHub) -> None:
    store = MemoryStore()
    entered = asyncio.Event()
    release = asyncio.Event()

    async def on_placed(event: OrderPlaced) -> None:
        if event.order_id == "o-held":
            entered.set()
            await release.wait()

    app = await _started_app(hub, store, on_placed)
    app.dead_letters._hub_wait = 0.05
    s = await acknowledged(hub)
    done = dead_letter("1", key="k0", payload=b'{"orderId":"o-1"}', parked_at_ms=CLOCK - 2)
    held = dead_letter("2", key="k1", payload=b'{"orderId":"o-held"}', parked_at_ms=CLOCK - 1)
    for letter in (done, held):
        await store.dead_letters.park(letter)
    local = asyncio.create_task(app.dead_letters.retry(held.id))
    await asyncio.wait_for(entered.wait(), 1.0)

    requests = [
        hub_pb2.ControlRequest(
            control_id="r-1", processor="default", dead_letter_retry=hub_pb2.DeadLetterRetry(letter_id=held.id)
        ),
        hub_pb2.ControlRequest(
            control_id="d-1", processor="default", dead_letter_discard=hub_pb2.DeadLetterDiscard(letter_id=held.id)
        ),
        hub_pb2.ControlRequest(
            control_id="a-1", processor="default", dead_letter_retry_all=hub_pb2.DeadLetterRetryAll()
        ),
    ]
    for request in requests:
        started = time.monotonic()
        await s.send(hub_pb2.ServerMessage(control=request))
        reply = await s.recv_control_reply(within=3.0)
        waited = time.monotonic() - started
        assert reply.control_id == request.control_id
        assert reply.refused.code == hub_pb2.CONTROL_REFUSAL_LOCKED, reply
        assert "is being retried on this instance; try again" in reply.refused.message
        assert 0.04 <= waited < 2.0
    # The retry-all retried the earlier key before it met the held letter, and says so.
    assert "1 retried" in reply.refused.message
    assert await store.dead_letters.get(done.id) is None
    release.set()
    assert (await local).result == "Retried"


async def test_the_hubs_retry_all_waits_once_for_all_the_letters_held_locally(hub: FakeHub) -> None:
    store = MemoryStore()
    gates = {"o-a": asyncio.Event(), "o-b": asyncio.Event()}
    entered: set[str] = set()

    async def on_placed(event: OrderPlaced) -> None:
        if event.order_id in gates:
            entered.add(event.order_id)
            await gates[event.order_id].wait()

    app = await _started_app(hub, store, on_placed)
    app.dead_letters._hub_wait = 0.5
    s = await acknowledged(hub)
    first = dead_letter("1", key="ka", payload=b'{"orderId":"o-a"}', parked_at_ms=CLOCK - 2)
    second = dead_letter("2", key="kb", payload=b'{"orderId":"o-b"}', parked_at_ms=CLOCK - 1)
    for letter in (first, second):
        await store.dead_letters.park(letter)
    local = [asyncio.create_task(app.dead_letters.retry(letter.id)) for letter in (first, second)]
    await eventually(lambda: entered == {"o-a", "o-b"})

    started = time.monotonic()
    await s.send(
        hub_pb2.ServerMessage(
            control=hub_pb2.ControlRequest(
                control_id="a-1", processor="default", dead_letter_retry_all=hub_pb2.DeadLetterRetryAll()
            )
        )
    )
    # The first letter is let go within the wait, the second after the wait's end but before a fresh wait of its own
    # would have ended: one deadline for the whole retry-all refuses it.
    await asyncio.sleep(0.3)
    gates["o-a"].set()
    await asyncio.sleep(0.35)
    gates["o-b"].set()
    reply = await s.recv_control_reply(within=3.0)
    waited = time.monotonic() - started
    assert reply.refused.code == hub_pb2.CONTROL_REFUSAL_LOCKED, reply
    assert f"dead letter {second.id} of processor default" in reply.refused.message
    assert waited < 1.0
    assert [(await task).result for task in local] == ["Retried", "Retried"]


async def test_two_instances_retrying_one_letter_apply_it_once(hub: FakeHub) -> None:
    store = MemoryStore()
    apps: list[App] = []
    for instance in ("i-1", "i-2"):
        app = new_app(hub, store=store, event_store=MemoryEventStore(), outbox_enabled=False, instance_id=instance)

        def bind(app: App) -> None:
            @app.event_handler
            async def on_placed(event: OrderPlaced) -> None:
                await app.events.publish(OrderPlaced(order_id=f"again-{event.order_id}"))
                await asyncio.sleep(0.02)

        bind(app)
        await app.start()
        apps.append(app)
    letter = dead_letter("1", key=None)
    await store.dead_letters.park(letter)
    outcomes = await asyncio.gather(*(app.dead_letters.retry(letter.id) for app in apps))
    assert sum(1 for outcome in outcomes if outcome.result == "Retried") <= 1
    assert await store.outbox.pending() <= 1
    # Whatever the race left, retrying until it is gone applies it exactly once.
    for app in apps:
        await app.dead_letters.retry(letter.id)
    assert await store.dead_letters.get(letter.id) is None
    assert await store.outbox.pending() == 1, "the handler's effects committed once"
    assert await store.processed.exists("processor:default:e-1")


async def test_the_shutdown_ends_a_local_retry_and_records_no_failure(hub: FakeHub) -> None:
    store = MemoryStore()
    entered = asyncio.Event()

    async def on_placed(event: OrderPlaced) -> None:
        entered.set()
        await asyncio.Event().wait()

    app = await _started_app(hub, store, on_placed)
    letter = dead_letter("1", key=None, attempts=2)
    await store.dead_letters.park(letter)
    retry = asyncio.create_task(app.dead_letters.retry(letter.id))
    await asyncio.wait_for(entered.wait(), 1.0)
    await app.shutdown(timeout=2.0)
    with pytest.raises(RuntimeError, match="shut down"):
        await retry
    assert await store.dead_letters.get(letter.id) == letter, "no failure recorded, nothing changed"
    assert await store.processed.exists("processor:default:e-1") is False


async def test_a_cancelled_local_retry_rolls_back_and_records_no_failure(hub: FakeHub) -> None:
    store = MemoryStore()
    entered = asyncio.Event()
    block = True

    async def on_placed(event: OrderPlaced) -> None:
        await app.events.publish(OrderPlaced(order_id="side-effect"))
        entered.set()
        if block:
            await asyncio.Event().wait()

    app = await _started_app(hub, store, on_placed)
    letter = dead_letter("1", key=None, attempts=2)
    await store.dead_letters.park(letter)
    retry = asyncio.create_task(app.dead_letters.retry(letter.id))
    await asyncio.wait_for(entered.wait(), 1.0)
    retry.cancel()
    with pytest.raises(asyncio.CancelledError):
        await retry
    assert await store.dead_letters.get(letter.id) == letter, "no failure recorded"
    assert await store.processed.exists("processor:default:e-1") is False
    assert await store.outbox.pending() == 0, "the handler's effects rolled back"
    block = False
    assert (await app.dead_letters.retry(letter.id)).result == "Retried", "the letter is not held any more"


async def test_a_local_retry_records_no_consumed_event(hub: FakeHub) -> None:
    store = MemoryStore()
    rec = TelemetryRecorder()
    app = new_app(hub, store=store, event_store=MemoryEventStore(), outbox_enabled=False, telemetry=rec)

    @app.event_handler
    async def on_placed(event: OrderPlaced) -> None:
        pass

    await app.start()
    letter = dead_letter("1", key=None)
    await store.dead_letters.park(letter)
    assert (await app.dead_letters.retry(letter.id)).result == "Retried"
    assert rec.consumed == []
    assert rec.handled == []
