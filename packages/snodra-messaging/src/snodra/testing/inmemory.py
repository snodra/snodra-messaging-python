"""A whole service on the in-memory stores, with no hub, no broker and no database.

:class:`InMemory` is an async context manager around an :class:`~snodra.App` built on
:class:`~snodra.MemoryStore` and :class:`~snodra.MemoryEventStore`. The registration hook runs before the app starts,
so a test registers its handlers where it would register them in the service::

    def register(app: App) -> None:
        @app.event_handler
        async def audit(note: AuditNote) -> None:
            ...

    async with InMemory("audit", register=register) as memory:
        event_id = await memory.publish(AuditNote("n-1", "hello"), key="n-1")
        await memory.await_processed(event_id)

:publish appends an event to the service's events source as another service would (the seven headers, a fresh id and
the event type's ``snodra-schema-version``, ``headers`` on top of them) and returns its id. When the service is the
default ``test``, the injected event's publisher is ``test-input``, so it is not mistaken for the service's own output;
an explicit ``source`` header still wins. :meth:`published` reads what
the service published, :meth:`dead_letters` what its processors parked, and :meth:`processed` their processed-event
markers. The ``await`` variants poll until the condition holds, at most a timeout, and fail with what they saw.

The app runs with `Settings.hub_enabled=False` (no hub): local commands and point queries (including shared queries)
run in-process. Unknown types fail as no handler. Gather, stream, subscription and :meth:`~snodra.App.ready` require a
hub and fail promptly.
"""

from __future__ import annotations

import asyncio
import time
import uuid
from collections.abc import Awaitable, Callable, Mapping
from typing import Any

from snodra._app import App
from snodra._codec import JsonCodec
from snodra._durations import duration_text
from snodra._events import DEFAULT_PROCESSOR, event_timestamp, processor_marker
from snodra._eventstore import Delivery, EventHeaders, OutgoingEvent
from snodra._eventstore_memory import MemoryEventStore
from snodra._ids import new_id
from snodra._messages import type_name, type_version
from snodra._settings import Settings
from snodra._store import DeadLetter, now_ms
from snodra._store_memory import MemoryStore

POLL = 0.02
"""How often an ``await`` variant looks again, in seconds."""

WITHIN = 5.0
"""The default timeout of an ``await`` variant, in seconds."""


class InMemory:
    """An app on the in-memory stores, started by ``async with`` and shut down by its end."""

    def __init__(
        self,
        service_name: str = "test",
        *,
        register: Callable[[App], None] | None = None,
        **settings: Any,
    ) -> None:
        self._settings = Settings(service_name=service_name, **(settings | {"hub_enabled": False}))
        self._store = MemoryStore()
        self._events = MemoryEventStore()
        self._codec = JsonCodec()
        self._service = service_name
        self._started = False
        self.app = App(self._settings, store=self._store, event_store=self._events)
        if register is not None:
            register(self.app)

    async def __aenter__(self) -> InMemory:
        await self.app.start()
        self._started = True
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, *exc: object) -> None:
        self._started = False
        await self.app.__aexit__(exc_type, *exc)

    async def publish(self, event: object, *, key: str | None = None, headers: Mapping[str, str] | None = None) -> str:
        """Publishes ``event`` to the service's events source as another service would; returns its id."""
        if not self._started:
            raise RuntimeError("the in-memory service is not started: use it as an async context manager")
        event_id = headers[EventHeaders.ID] if headers and EventHeaders.ID in headers else new_id()
        if not event_id.strip():
            raise ValueError("a published event needs a nonblank id")
        trace = uuid.uuid4().hex
        all_headers = {
            EventHeaders.TYPE: type_name(event),
            EventHeaders.ID: event_id,
            EventHeaders.CORRELATION_ID: event_id,
            EventHeaders.TIMESTAMP: event_timestamp(now_ms()),
            EventHeaders.SOURCE: "test-input" if self._service == "test" else "test",
            EventHeaders.USER_ID: "",
            EventHeaders.TRACEPARENT: f"00-{trace}-{trace[:16]}-01",
            EventHeaders.SCHEMA_VERSION: str(type_version(event)),
        }
        all_headers.update(headers or {})
        await self._events.publish(
            OutgoingEvent(
                source=self._settings.events_source,
                id=event_id,
                type_name=all_headers[EventHeaders.TYPE],
                key=key,
                headers=all_headers,
                payload=self._codec.encode(event),
            )
        )
        return event_id

    def published(self) -> list[Delivery]:
        """What the service published, oldest first (its ``source`` header is the service)."""
        return self._events._testing_events(self._settings.events_source, self._service)

    async def await_published(self, count: int, within: float = WITHIN) -> list[Delivery]:
        """Waits until the service published at least ``count`` events; returns them all."""
        return await self._poll(
            f"{count} event(s) published",
            within,
            lambda: _done(self.published()),
            lambda seen: len(seen) >= count,
        )

    async def dead_letters(self, processor: str | None = None) -> list[DeadLetter]:
        """The dead letters of ``processor`` (every processor's when None), by parked time."""
        return await self._store.dead_letters.list(processor)

    async def await_dead_letters(
        self,
        count: int = 1,
        *,
        processor: str | None = None,
        within: float = WITHIN,
    ) -> list[DeadLetter]:
        """Waits until ``processor`` has at least ``count`` dead letters; returns them all."""
        return await self._poll(
            f"{count} dead letter(s) of {processor or 'any processor'}",
            within,
            lambda: self.dead_letters(processor),
            lambda seen: len(seen) >= count,
        )

    def processed(self) -> list[str]:
        """The processed-event markers the service committed, in write order."""
        return self._store._testing_processed_markers()

    async def await_processed(
        self,
        event_id: str,
        processor: str = DEFAULT_PROCESSOR,
        within: float = WITHIN,
    ) -> None:
        """Waits until ``processor`` handled the event ``event_id`` (its marker is committed)."""
        processor = processor or DEFAULT_PROCESSOR
        marker = processor_marker(processor, event_id)
        await self._poll(
            f"event {event_id} processed by {processor}",
            within,
            lambda: _done(self._store.processed_exists(marker)),
            lambda seen: seen,
        )

    async def _poll[T](
        self,
        what: str,
        within: float,
        read: Callable[[], Awaitable[T]],
        done: Callable[[T], bool],
    ) -> T:
        deadline = time.monotonic() + within
        while True:
            seen = await read()
            if done(seen):
                return seen
            if time.monotonic() > deadline:
                raise AssertionError(f"{what} within {duration_text(within)}; saw {seen!r}")
            await asyncio.sleep(POLL)


async def _done[T](value: T) -> T:
    """Hands a synchronous read to :meth:`InMemory._poll`."""
    return value


__all__ = ["InMemory"]
