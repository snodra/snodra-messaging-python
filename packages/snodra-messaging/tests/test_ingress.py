"""The external-event ingress: an event from outside applied once by its delivery id, to the handlers and the sagas."""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import dataclass
from typing import Any

import pytest
import snodra
from helpers import new_app
from snodra import (
    INGRESS_MARKER_PREFIX,
    App,
    ConfigurationError,
    Conflict,
    IngressResult,
    MemoryEventStore,
    MessageInfo,
    ProcessedMarker,
    SagaContext,
    current_caller,
    current_message,
    message_type,
    saga_start,
)
from snodra._store_memory import MemoryStore


@message_type("wh.Hook")
@dataclass(frozen=True)
class Hook:
    job_id: str
    status: str


@message_type("wh.Hook", version=2)
@dataclass(frozen=True)
class HookV2:
    job_id: str
    status: str
    printer: str


@message_type("wh.Other")
@dataclass(frozen=True)
class Other:
    value: str


class JobSaga:
    job_id: str | None = None
    hooks: int = 0

    @saga_start("job_id")
    async def on(self, event: Hook, ctx: SagaContext) -> None:
        self.job_id = event.job_id
        self.hooks += 1


class Handlers:
    """The ordinary handler of the webhook's event, in ``default`` and in a named processor; fails while
    ``failures_left`` is positive, and waits for ``gate`` when one is set."""

    def __init__(self) -> None:
        self.seen: list[str] = []
        self.mail: list[str] = []
        self.infos: list[MessageInfo] = []
        self.failures_left = 0
        self.gate: asyncio.Event | None = None
        self.entered = asyncio.Event()


async def _app(hub: Any, *, sagas: bool = True, clock: Any = None) -> tuple[App, MemoryStore, Handlers]:
    store = MemoryStore()
    app = new_app(
        hub,
        store=store,
        event_store=MemoryEventStore(),
        outbox_enabled=False,
        consumer_enabled=False,
        _clock=clock,
    )
    handlers = Handlers()
    if sagas:
        app.saga("wh.Job")(JobSaga)

    @app.event_handler
    async def on_hook(event: Hook) -> None:
        info = current_message()
        assert info is not None
        handlers.infos.append(info)
        handlers.entered.set()
        if handlers.gate is not None:
            await handlers.gate.wait()
        if handlers.failures_left > 0:
            handlers.failures_left -= 1
            raise RuntimeError("handler failed on purpose")
        handlers.seen.append(event.job_id)

    @app.event_handler(processing_group="mail")
    async def mail_hook(event: Hook) -> None:
        handlers.mail.append(event.job_id)

    await app.start()
    return app, store, handlers


async def _hooks(store: MemoryStore, job_id: str) -> int | None:
    live = await store.sagas.sagas.find_live("wh.Job", "job_id", job_id)
    if not live:
        return None
    assert len(live) == 1
    hooks: int = json.loads(live[0].state)["hooks"]
    return hooks


async def test_an_accepted_event_reaches_handlers_and_sagas(hub: Any) -> None:
    app, store, handlers = await _app(hub)

    result = await app.accept_external("printer", "evt-1", Hook("j1", "done"))

    # Synchronous: the handlers and the saga have run, and committed, by the time the call returned.
    assert result is IngressResult.ACCEPTED
    assert handlers.seen == ["j1"]
    assert handlers.mail == ["j1"], "every processor with a handler of the type"
    assert await _hooks(store, "j1") == 1
    assert await store.processed.exists("processor:default:printer:evt-1"), "the dedupe id is <source>:<dedupeKey>"
    assert await store.processed.exists("processor:mail:printer:evt-1")
    assert await store.sagas.markers.exists("saga:wh.Job:printer:evt-1")
    assert await store.processed.exists("ingress:printer:evt-1")
    assert INGRESS_MARKER_PREFIX == "ingress:"


async def test_the_same_key_again_is_a_duplicate(hub: Any) -> None:
    app, store, handlers = await _app(hub)

    assert await app.accept_external("printer", "evt-2", Hook("j2", "done")) is IngressResult.ACCEPTED
    assert await app.accept_external("printer", "evt-2", Hook("j2", "done")) is IngressResult.DUPLICATE
    assert await app.accept_external("printer", "evt-3", Hook("j2", "again")) is IngressResult.ACCEPTED
    # The same key of another source is another event.
    assert await app.accept_external("carrier", "evt-2", Hook("j2", "other")) is IngressResult.ACCEPTED

    assert handlers.seen == ["j2", "j2", "j2"]
    assert await _hooks(store, "j2") == 3


async def test_two_simultaneous_deliveries_apply_once(hub: Any) -> None:
    app, store, handlers = await _app(hub)
    handlers.gate = asyncio.Event()

    first = asyncio.create_task(app.accept_external("printer", "evt-5", Hook("j5", "done")))
    second = asyncio.create_task(app.accept_external("printer", "evt-5", Hook("j5", "done")))
    await asyncio.wait_for(handlers.entered.wait(), 2.0)
    await asyncio.sleep(0.05)  # the second delivery is in flight meanwhile
    handlers.gate.set()
    results = await asyncio.wait_for(asyncio.gather(first, second, return_exceptions=True), 5.0)

    # Both may dispatch; the markers apply the event once. The second caller gets the store's answer for the marker
    # both write at once: DUPLICATE, or the in-memory store's write conflict.
    accepted = [r for r in results if r is IngressResult.ACCEPTED]
    others = [r for r in results if r is not IngressResult.ACCEPTED]
    assert len(accepted) == 1, results
    assert len(others) == 1
    assert others[0] is IngressResult.DUPLICATE or isinstance(others[0], Conflict), results
    assert handlers.seen == ["j5"]
    assert handlers.mail == ["j5"]
    assert await _hooks(store, "j5") == 1
    # The partner's retry of the delivery that failed is a duplicate.
    assert await app.accept_external("printer", "evt-5", Hook("j5", "done")) is IngressResult.DUPLICATE
    assert handlers.seen == ["j5"]


async def test_a_delivery_finished_elsewhere_meanwhile_is_a_duplicate(hub: Any) -> None:
    app, store, handlers = await _app(hub)
    handlers.gate = asyncio.Event()

    call = asyncio.create_task(app.accept_external("printer", "evt-6", Hook("j6", "done")))
    await asyncio.wait_for(handlers.entered.wait(), 2.0)
    # Another instance finishes the same delivery while this one handles it: its marker is there first.
    assert await store.processed.record(ProcessedMarker("ingress:printer:evt-6", "wh.Hook", 1), tx=store.plain())
    handlers.gate.set()

    assert await asyncio.wait_for(call, 5.0) is IngressResult.DUPLICATE


async def test_a_handler_failure_propagates_and_leaves_no_marker(hub: Any) -> None:
    app, store, handlers = await _app(hub)
    handlers.failures_left = 1

    with pytest.raises(RuntimeError, match="handler failed on purpose"):
        await app.accept_external("printer", "evt-4", Hook("j4", "done"))
    assert not await store.processed.exists("ingress:printer:evt-4")
    assert not await store.processed.exists("processor:default:printer:evt-4"), "rolled back with the handler"
    assert handlers.mail == ["j4"], "another processor's handler is not held back by the failure"
    assert await _hooks(store, "j4") == 1, "stage 1 failed but the saga stage ran"

    # The partner's retry is not a duplicate: it is applied, and only where it was not applied yet.
    assert await app.accept_external("printer", "evt-4", Hook("j4", "done")) is IngressResult.ACCEPTED
    assert handlers.seen == ["j4"]
    assert handlers.mail == ["j4"]
    assert await _hooks(store, "j4") == 1, "the retry did not apply it to the saga a second time"
    assert await store.processed.exists("ingress:printer:evt-4")


async def test_an_event_nobody_handles_is_accepted(hub: Any, caplog: pytest.LogCaptureFixture) -> None:
    app, store, handlers = await _app(hub)

    with caplog.at_level(logging.WARNING, logger="snodra"):
        assert await app.accept_external("printer", "evt-7", Other("x")) is IngressResult.ACCEPTED
    assert not await store.processed.exists("ingress:printer:evt-7"), "no marker: nothing was applied"
    assert any("evt-7" in r.getMessage() and "wh.Other" in r.getMessage() for r in caplog.records)
    # Asked again, the answer is the same: the partner must not retry what this service never uses.
    assert await app.accept_external("printer", "evt-7", Other("x")) is IngressResult.ACCEPTED
    assert handlers.seen == []


async def test_a_reserved_or_blank_source_is_refused(hub: Any) -> None:
    app, _store, handlers = await _app(hub)

    for name in ("processor", "saga", "ingress", "failed", "failed:x", "processor:orders"):
        with pytest.raises(ValueError, match=f"'{name}'.*reserved"):
            await app.accept_external(name, "k-1", Hook("j", "done"))
    for blank in ("", "  "):
        with pytest.raises(ValueError, match="source"):
            await app.accept_external(blank, "k-1", Hook("j", "done"))
        with pytest.raises(ValueError, match="dedupe key"):
            await app.accept_external("printer", blank, Hook("j", "done"))
    assert handlers.seen == []
    assert handlers.infos == []


async def test_another_version_of_the_type_is_skipped(hub: Any, caplog: pytest.LogCaptureFixture) -> None:
    now = [1_000_000]
    app, store, handlers = await _app(hub, clock=lambda: now[0])

    with caplog.at_level(logging.INFO, logger="snodra"):
        assert await app.accept_external("printer", "evt-8", HookV2("j8", "done", "p")) is IngressResult.ACCEPTED
        assert await app.accept_external("printer", "evt-9", HookV2("j8", "done", "p")) is IngressResult.ACCEPTED
        now[0] += 60_000
        assert await app.accept_external("printer", "evt-10", HookV2("j8", "done", "p")) is IngressResult.ACCEPTED

    assert handlers.seen == []
    assert handlers.mail == []
    assert await _hooks(store, "j8") is None
    for key in ("evt-8", "evt-9", "evt-10"):
        assert not await store.processed.exists(f"ingress:printer:{key}")
    skipped = [r.getMessage() for r in caplog.records if "another version" in r.getMessage()]
    assert len(skipped) == 2, f"at most once a minute per source, type and version: {skipped}"
    assert "evt-8" in skipped[0]
    assert "evt-10" in skipped[1]


async def test_the_handler_sees_the_dedupe_id_and_the_source(hub: Any) -> None:
    app, _store, handlers = await _app(hub)

    await app.accept_external("printer", "evt-11", Hook("j11", "done"))
    await app.accept_external(
        "printer", "evt-12", Hook("j12", "done"), headers={"correlationId": "c-9", "x-partner": "acme"}
    )

    plain, given = handlers.infos
    assert plain.id == "printer:evt-11"
    assert plain.type == "wh.Hook"
    assert plain.correlation_id == "printer:evt-11", "the dedupe id without a correlation id header"
    assert plain.headers["id"] == "printer:evt-11"
    assert plain.headers["type"] == "wh.Hook"
    assert plain.headers["source"] == "printer"
    assert plain.headers["snodra-schema-version"] == "1"
    assert given.id == "printer:evt-12"
    assert given.correlation_id == "c-9"
    assert given.headers["x-partner"] == "acme"


async def test_it_needs_a_started_app_with_a_message_store(hub: Any) -> None:
    app = new_app(hub)
    with pytest.raises(RuntimeError, match="started"):
        await app.accept_external("printer", "evt-13", Hook("j", "done"))
    await app.start()
    with pytest.raises(ConfigurationError, match="message store"):
        await app.accept_external("printer", "evt-13", Hook("j", "done"))


async def test_a_service_without_sagas_takes_events_from_outside(hub: Any) -> None:
    app, _store, handlers = await _app(hub, sagas=False)

    assert await app.accept_external("printer", "evt-14", Hook("j14", "done")) is IngressResult.ACCEPTED
    assert await app.accept_external("printer", "evt-14", Hook("j14", "done")) is IngressResult.DUPLICATE
    assert handlers.seen == ["j14"]


@message_type("wh.Signed")
@dataclass(frozen=True)
class Signed:
    job_id: str


@message_type("wh.Printed")
@dataclass(frozen=True)
class Printed:
    job_id: str


async def test_an_event_from_outside_has_no_caller_and_no_user(hub: Any) -> None:
    from snodra._propagation import outgoing_headers

    store = MemoryStore()
    app = new_app(hub, store=store, event_store=MemoryEventStore(), outbox_enabled=False, consumer_enabled=False)
    seen: dict[str, Any] = {}

    @app.event_handler
    async def on_signed(event: Signed) -> None:
        info = current_message()
        assert info is not None
        seen["headers"] = dict(info.headers)
        seen["caller"] = current_caller()
        seen["outgoing"] = outgoing_headers(None, forward_jwt=True)  # what a command sent from here would carry
        await app.events.publish(Printed(event.job_id), key=event.job_id)

    await app.start()
    identity = {
        "userId": "alice",
        "USERID": "mallory",
        "authorization": "Bearer partner-token",
        "Authorization": "Bearer other-token",
        "x-partner": "acme",
    }
    assert await app.accept_external("printer", "evt-20", Signed("j20"), headers=identity) is IngressResult.ACCEPTED

    assert seen["caller"] is None
    assert {name.lower() for name in seen["headers"]}.isdisjoint({"userid", "authorization"}), seen["headers"]
    assert seen["headers"]["x-partner"] == "acme", "other headers reach the handler"
    assert "authorization" not in {name.lower() for name in seen["outgoing"]}, "no token is forwarded"
    (entry,) = await store.outbox.claim("test", 30.0, 10)
    assert entry.type_name == "wh.Printed"
    assert entry.headers["userId"] == "", "an event published for an event from outside carries no user"


def test_the_names_are_public() -> None:
    for name in ("INGRESS_MARKER_PREFIX", "IngressResult"):
        assert name in snodra.__all__
