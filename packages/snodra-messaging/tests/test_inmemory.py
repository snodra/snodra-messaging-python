"""The in-memory service helper: a whole app on the memory stores, with no hub and no broker."""

from __future__ import annotations

import asyncio
import json
from dataclasses import dataclass
from typing import Any

import pytest
from snodra import (
    App,
    ConfigurationError,
    ErrorCode,
    HubError,
    NeverSent,
    SagaCommandFailed,
    SagaContext,
    current_message,
    message_type,
    saga_command_failed,
    saga_start,
)
from snodra.testing import InMemory


@message_type("fixture.AuditNote")
@dataclass(frozen=True)
class AuditNote:
    note_id: str
    text: str


@message_type("fixture.AuditDone")
@dataclass(frozen=True)
class AuditDone:
    note_id: str


async def _call(app: App, kind: str, message: object) -> None:
    if kind == "command":
        await app.commands.send(message)
    elif kind == "query":
        await app.queries.send(message, AuditNote)
    elif kind == "gather":
        await app.queries.scatter_gather(message, AuditNote)
    elif kind == "stream":
        async with app.queries.stream(message, AuditNote):
            pytest.fail("stream opened")
    else:
        async with app.queries.subscribe(message, AuditNote, AuditNote):
            pytest.fail("subscription opened")


async def test_a_published_event_reaches_the_handler_and_is_read_back() -> None:
    seen: list[AuditNote] = []

    def register(app: App) -> None:
        @app.event_handler
        async def audit(note: AuditNote) -> None:
            seen.append(note)

    async with InMemory("audit", register=register) as memory:
        event_id = await memory.publish(AuditNote("n-1", "hello"), key="n-1")
        assert isinstance(event_id, str)
        assert event_id
        await memory.await_processed(event_id)
        assert seen == [AuditNote("n-1", "hello")]
        assert f"processor:default:{event_id}" in memory.processed()
        assert memory.published() == []


async def test_what_the_service_publishes_is_read_back_with_its_source() -> None:
    def register(app: App) -> None:
        @app.event_handler
        async def audit(note: AuditNote) -> None:
            await app.events.publish(AuditDone(note.note_id), key=note.note_id)

    async with InMemory("audit", register=register) as memory:
        await memory.publish(AuditNote("n-1", "hello"), key="n-1")
        [delivery] = await memory.await_published(1)
        assert delivery.key == "n-1"
        assert delivery.headers["source"] == "audit"
        assert delivery.headers["type"] == "fixture.AuditDone"
        assert json.loads(delivery.payload) == {"noteId": "n-1"}


async def test_a_dead_letter_is_read_back_and_awaited() -> None:
    def register(app: App) -> None:
        @app.event_handler
        async def audit(note: AuditNote) -> None:
            raise RuntimeError("boom")

    async with InMemory("audit", register=register, consumer_max_attempts=1) as memory:
        await memory.publish(AuditNote("n-1", "hello"), key="n-1")
        [letter] = await memory.await_dead_letters(1)
        assert letter.processor == "default"
        assert letter.event_type == "fixture.AuditNote"
        assert letter.error.type_name == "RuntimeError"


async def test_an_in_memory_wait_that_runs_out_says_what_it_saw() -> None:
    async with InMemory("audit") as memory:
        with pytest.raises(AssertionError, match=r"within 0.05s; saw \[\]"):
            await memory.await_published(1, within=0.05)


async def test_the_registration_hook_runs_before_the_app_starts() -> None:
    registered: list[Any] = []

    def register(app: App) -> None:
        registered.append(app)

        @app.event_handler
        async def audit(note: AuditNote) -> None:
            pass

    async with InMemory("audit", register=register) as memory:
        assert registered == [memory.app]
        assert memory.app is not None


async def test_default_input_is_not_service_output() -> None:
    async with InMemory() as memory:
        await memory.publish(AuditDone("input"))
        with pytest.raises(AssertionError, match=r"saw \[\]"):
            await memory.await_published(1, within=0)
        event_id = await memory.publish(AuditDone("output"), headers={"source": "test"})
        assert [d.headers["id"] for d in memory.published()] == [event_id]


async def test_publish_returns_the_id_the_processor_commits() -> None:
    memory = InMemory()

    @memory.app.event_handler
    async def audit(note: AuditNote) -> None:
        assert current_message() is not None

    async with memory:
        event_id = await memory.publish(AuditNote("a", "hello"), headers={"id": "known"})
        assert event_id == "known"
        await memory.await_processed(event_id, processor="")
        with pytest.raises(ValueError, match="id"):
            await memory.publish(AuditNote("a", "hello"), headers={"id": " "})


async def test_output_order_is_append_order_even_with_one_timestamp(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("snodra._eventstore_memory._now_ms", lambda: 1000)
    async with InMemory() as memory:
        for n in range(5):
            await memory.app.events.publish(AuditDone(str(n)))
        deliveries = await memory.await_published(5)
        assert [json.loads(d.payload)["noteId"] for d in deliveries] == list("01234")
        assert [(d.segment, d.position) for d in deliveries] == [
            ("0", "0"),
            ("1", "0"),
            ("2", "0"),
            ("3", "0"),
            ("0", "1"),
        ]


@pytest.mark.parametrize("exceptional", [False, True])
async def test_hubless_lifecycle(exceptional: bool) -> None:
    before = asyncio.all_tasks()
    memory = InMemory(hub_address=("dns:///invalid.example:7000",))

    async def run() -> None:
        async with memory:
            assert memory.app._connections() == []
            assert not any(t.get_name().startswith("snodra:hubs:") for t in asyncio.all_tasks() - before)
            with pytest.raises(RuntimeError, match="no hub"):
                await memory.app.ready(timeout=0.1)
            if exceptional:
                raise LookupError("test body")

    if exceptional:
        with pytest.raises(LookupError, match="test body"):
            await run()
    else:
        await run()
    assert not [t for t in asyncio.all_tasks() - before if t.get_name().startswith("snodra:")]
    with pytest.raises(RuntimeError, match="not started"):
        await memory.publish(AuditDone("late"))


async def test_a_shutdown_error_does_not_replace_the_test_error(monkeypatch: pytest.MonkeyPatch) -> None:
    memory = InMemory()
    close = memory.app._pool.close

    async def close_with_error() -> None:
        await close()
        raise RuntimeError("crash reported at close")

    monkeypatch.setattr(memory.app._pool, "close", close_with_error)
    with pytest.raises(LookupError, match="test failed"):
        async with memory:
            raise LookupError("test failed")
    with pytest.raises(RuntimeError, match="not started"):
        await memory.publish(AuditDone("late"))


async def test_always_route_through_hub_needs_a_hub() -> None:
    with pytest.raises(ConfigurationError, match=r"always_route_through_hub.*hub"):
        async with InMemory(always_route_through_hub=True):
            pytest.fail("started without a hub")


@pytest.mark.parametrize("shared", [False, True])
async def test_hubless_point_calls_use_own_handlers(shared: bool) -> None:
    memory = InMemory(request_timeout=0.05)

    @memory.app.command_handler
    async def note(cmd: AuditNote) -> AuditDone:
        return AuditDone(cmd.note_id)

    @memory.app.query_handler(shared=shared)
    async def lookup(query: AuditDone) -> AuditNote:
        return AuditNote(query.note_id, "got it")

    async with memory:
        assert await memory.app.commands.send(AuditNote("n", "note"), AuditDone) == AuditDone("n")
        assert await memory.app.queries.send(AuditDone("n"), AuditNote) == AuditNote("n", "got it")


@pytest.mark.parametrize("kind", ["command", "query", "gather", "stream", "subscribe"])
async def test_hubless_remote_calls_fail_without_waiting(kind: str) -> None:
    async with InMemory() as memory, asyncio.timeout(0.3):
        app = memory.app
        message = AuditDone("absent")
        if kind in ("command", "query"):
            with pytest.raises(HubError, match=r"no handler for type fixture\.AuditDone") as failure:
                await _call(app, kind, message)
            assert failure.value.code is ErrorCode.NO_HANDLER
        else:
            with pytest.raises(NeverSent, match="no hub"):
                await _call(app, kind, message)


async def test_saga_commands_are_local_or_permanent_no_handler() -> None:
    @dataclass
    class AuditSaga:
        @saga_start("note_id")
        async def started(self, event: AuditNote, ctx: SagaContext) -> None:
            ctx.send(AuditDone(event.note_id))
            ctx.send(AuditNote(event.note_id, "no handler"))

        @saga_command_failed
        async def failed(self, notice: SagaCommandFailed, ctx: SagaContext) -> None:
            ctx.publish(AuditDone(notice.reason))

    memory = InMemory("audit")
    memory.app.saga()(AuditSaga)
    seen: list[AuditDone] = []

    @memory.app.command_handler
    async def record(cmd: AuditDone) -> None:
        seen.append(cmd)

    async with memory:
        await memory.publish(AuditNote("n", "start"))
        [result] = await memory.await_published(1, within=3)
        assert json.loads(result.payload) == {"noteId": "NO_HANDLER"}
        assert seen == [AuditDone("n")]
