"""The in-memory service helper: a whole app on the memory stores, with no hub and no broker."""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any

import pytest
from snodra import App, message_type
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
            await app.publish(AuditDone(note.note_id), key=note.note_id)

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


def test_an_in_memory_service_runs_without_a_hub() -> None:
    memory = InMemory("audit")
    assert memory.app.hub_ids() == []
