"""External topic sources: a partner's records read in a subscription of their own, translated into this service's
events and applied once, locally, to its handlers and sagas.

The partner's topic is a source of an in-memory event store (one segment, so positions are 0, 1, 2...), read through a
provider that records what the reader acknowledges and can fail one acknowledgement or one ``next`` on purpose.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import logging
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Any

import pytest
from helpers import SCALED, eventually, new_app
from snodra import (
    App,
    ConfigurationError,
    DecodeError,
    Delivery,
    EventStoreSubscription,
    ExternalRecord,
    ExternalSourceProvider,
    ExternalTranslator,
    Failed,
    MemoryEventStore,
    MessageInfo,
    OutgoingEvent,
    RegistrationClosed,
    SagaContext,
    SegmentStatus,
    SubscriptionEvent,
    SubscriptionSpec,
    TranslatedEvent,
    current_caller,
    current_message,
    message_type,
    saga_start,
)
from snodra._store_memory import MemoryStore
from snodra._timings import Timings

TOPIC = "partner.printer"
GROUP = "orders-service.external.printer"
FAST = replace(SCALED, event_handler_backoff=0.01, event_resubscribe_min=0.01, event_resubscribe_max=0.05)


@message_type("ek.Replied")
@dataclass(frozen=True)
class Replied:
    job_id: str
    status: str


class JobSaga:
    job_id: str | None = None
    replies: int = 0

    @saga_start("job_id")
    async def on(self, event: Replied, ctx: SagaContext) -> None:
        self.job_id = event.job_id
        self.replies += 1


class _Recording:
    """The partner topic's subscription, as the reader gets it: every acknowledgement is recorded."""

    def __init__(self, inner: EventStoreSubscription, source: PartnerTopic) -> None:
        self._inner = inner
        self._source = source
        self._again: Delivery | None = None

    async def next(self) -> SubscriptionEvent:
        if self._source.fail_next > 0:
            self._source.fail_next -= 1
            self._source.error = "the broker refused the fetch"
            raise Failed("the partner's broker went away")
        if self._again is not None:
            again, self._again = self._again, None
            return again
        event = await self._inner.next()
        if isinstance(event, Delivery) and self._source.redeliver > 0:
            self._source.redeliver -= 1
            self._again = event  # handed out twice, as after a rebalance before the commit
        return event

    async def ack(self, segment: str, position: str) -> None:
        if self._source.fail_ack > 0:
            self._source.fail_ack -= 1
            raise Failed("the acknowledgement was lost")
        self._source.acked.append(f"{segment}@{position}")
        await self._inner.ack(segment, position)

    async def redeliver(self, segment: str, position: str) -> None:
        await self._inner.redeliver(segment, position)

    def pause(self) -> None:
        self._inner.pause()

    def resume(self) -> None:
        self._inner.resume()

    def segments(self) -> list[SegmentStatus]:
        return self._inner.segments()

    def take_error(self) -> str | None:
        error, self._source.error = self._source.error, None
        return error if error is not None else self._inner.take_error()

    async def close(self) -> None:
        self._source.closed += 1
        await self._inner.close()


class PartnerTopic:
    """An :class:`ExternalSourceProvider` over a source of an in-memory event store."""

    def __init__(self, events: MemoryEventStore, topic: str = TOPIC, group: str = GROUP) -> None:
        self._events = events
        self._topic = topic
        self._group = group
        self.subscribes = 0
        self.closed = 0
        self.acked: list[str] = []
        self.fail_ack = 0
        self.fail_next = 0
        self.redeliver = 0
        self.error: str | None = None

    @property
    def source(self) -> str:
        return self._topic

    @property
    def subscription(self) -> str:
        return self._group

    async def subscribe(self) -> EventStoreSubscription:
        self.subscribes += 1
        inner = await self._events.subscribe(SubscriptionSpec(name=self._group, source=self._topic))
        return _Recording(inner, self)

    async def produce(self, value: dict[str, Any], headers: dict[str, str] | None = None, key: str = "k") -> None:
        """A record as the partner produces it: its own JSON, its own headers, none of the suite's."""
        await self._events.publish(
            OutgoingEvent(
                source=self._topic,
                id="",
                type_name="",
                key=key,
                headers=dict(headers or {}),
                payload=json.dumps(value).encode(),
            )
        )


class Translator:
    """``{"jobId", "status", "eventId"?}``: status ``ignore`` is ignored, ``boom`` fails, ``garbled`` is invalid."""

    def __init__(self) -> None:
        self.calls = 0
        self.records: list[ExternalRecord] = []

    def __call__(self, record: ExternalRecord) -> TranslatedEvent | None:
        self.calls += 1
        self.records.append(record)
        tree = json.loads(record.payload)
        status = tree["status"]
        if status == "ignore":
            return None
        if status == "boom":
            raise RuntimeError("cannot translate")
        if status == "garbled":
            raise DecodeError("the partner's record is not a reply")
        return TranslatedEvent(Replied(tree["jobId"], status), dedupe_key=tree.get("eventId"))


class Handlers:
    def __init__(self) -> None:
        self.seen: list[str] = []
        self.calls: list[str] = []
        self.infos: list[MessageInfo] = []
        self.callers: list[object] = []


async def _app(
    hub: Any,
    *,
    sagas: bool = True,
    max_attempts: int = 3,
    store: MemoryStore | None = None,
    translator: ExternalTranslator | None = None,
    timings: Timings = FAST,
) -> tuple[App, MemoryStore, PartnerTopic, Translator, Handlers]:
    store = MemoryStore() if store is None else store
    app = new_app(
        hub,
        store=store,
        event_store=MemoryEventStore(),
        outbox_enabled=False,
        consumer_enabled=False,  # the service's own processors do not run: the source reads whatever that says
        consumer_max_attempts=max_attempts,
        _timings=timings,
    )
    partner = PartnerTopic(MemoryEventStore(segments=1))
    translate = Translator()
    handlers = Handlers()
    if sagas:
        app.saga("ek.Job")(JobSaga)

    @app.event_handler
    async def on_replied(event: Replied) -> None:
        info = current_message()
        assert info is not None
        handlers.calls.append(event.job_id)
        handlers.infos.append(info)
        handlers.callers.append(current_caller())
        if event.status == "poison":
            raise RuntimeError("the handler cannot take it")
        handlers.seen.append(event.job_id)

    app.external_source("printer", partner)(translate if translator is None else translator)
    await app.start()
    return app, store, partner, translate, handlers


async def _replies(store: MemoryStore, job_id: str) -> int | None:
    live = await store.sagas.sagas.find_live("ek.Job", "job_id", job_id)
    if not live:
        return None
    replies: int = json.loads(live[0].state)["replies"]
    return replies


async def test_a_record_is_translated_and_dispatched_once(hub: Any) -> None:
    app, store, partner, translate, handlers = await _app(hub)

    await partner.produce({"jobId": "j1", "status": "done"}, headers={"x-partner": "acme"})
    await eventually(lambda: partner.acked == ["0@0"], within=5.0)

    assert handlers.seen == ["j1"]
    assert await _replies(store, "j1") == 1, "the saga took it too"
    record = translate.records[0]
    assert record.source == TOPIC
    assert record.key == "k"
    assert record.headers == {"x-partner": "acme"}
    assert json.loads(record.payload) == {"jobId": "j1", "status": "done"}
    assert (record.segment, record.position) == ("0", "0")
    # The dedupe id is the source's name, the segment and the position; every stage's marker carries it.
    assert await store.processed.exists("processor:default:printer:0:0")
    assert await store.sagas.markers.exists("saga:ek.Job:printer:0:0")
    assert not await store.processed.exists("ingress:printer:0:0"), "a source writes no ingress marker"
    # Dispatched locally: nothing went to the service's own events.
    assert await store.outbox.claim("test", 1.0, 10) == []
    assert partner.subscribes == 1
    assert app.stopped_sources == frozenset()


async def test_a_redelivered_record_is_applied_once(hub: Any) -> None:
    _application, store, partner, translate, handlers = await _app(hub)
    partner.redeliver = 1  # the record is handed out a second time

    await partner.produce({"jobId": "j2", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0", "0@0"], within=5.0)

    assert translate.calls == 2, "read twice"
    assert handlers.seen == ["j2"], "applied once"
    assert await _replies(store, "j2") == 1


async def test_a_failed_acknowledgement_does_not_end_the_subscription(
    hub: Any, caplog: pytest.LogCaptureFixture
) -> None:
    _application, _store, partner, _translate, handlers = await _app(hub)
    partner.fail_ack = 1

    with caplog.at_level(logging.WARNING, logger="snodra"):
        await partner.produce({"jobId": "j13", "status": "done"})
        await partner.produce({"jobId": "j14", "status": "done"})
        await eventually(lambda: partner.acked == ["0@1"], within=5.0)

    assert handlers.seen == ["j13", "j14"]
    assert partner.subscribes == 1, "logged, and the reading went on in the same subscription"
    assert partner.closed == 0
    assert any("acknowledging" in r.getMessage() and "0@0" in r.getMessage() for r in caplog.records)


async def test_a_translators_dedupe_key_wins(hub: Any) -> None:
    _application, store, partner, translate, handlers = await _app(hub)

    await partner.produce({"jobId": "j3", "status": "done", "eventId": "evt-1"})
    await partner.produce({"jobId": "j3", "status": "done", "eventId": "evt-1"})
    await partner.produce({"jobId": "j3", "status": "again", "eventId": "evt-2"})
    await eventually(lambda: partner.acked == ["0@0", "0@1", "0@2"], within=5.0)

    assert translate.calls == 3
    assert handlers.seen == ["j3", "j3"], "evt-1 once, evt-2 once"
    assert await _replies(store, "j3") == 2
    assert await store.processed.exists("processor:default:printer:evt-1")
    assert await store.sagas.markers.exists("saga:ek.Job:printer:evt-1")
    assert await store.processed.exists("processor:default:printer:evt-2")
    assert await store.sagas.markers.exists("saga:ek.Job:printer:evt-2")
    assert not await store.processed.exists("processor:default:printer:0:1")
    for key in ("evt-1", "evt-2", "0:0", "0:1", "0:2"):
        assert not await store.processed.exists(f"ingress:printer:{key}")


async def test_a_none_translation_is_acknowledged_without_a_marker(hub: Any) -> None:
    _application, store, partner, translate, handlers = await _app(hub)

    await partner.produce({"jobId": "skipped", "status": "ignore"})
    await partner.produce({"jobId": "j4", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0", "0@1"], within=5.0)

    assert translate.calls == 2
    assert handlers.seen == ["j4"]
    assert await _replies(store, "skipped") is None
    assert not await store.processed.exists("processor:default:printer:0:0"), "an ignored record leaves no marker"
    assert await store.processed.exists("processor:default:printer:0:1")


async def test_a_poison_record_is_skipped_after_its_attempts(hub: Any, caplog: pytest.LogCaptureFixture) -> None:
    _application, store, partner, translate, handlers = await _app(hub, sagas=False, max_attempts=3)

    with caplog.at_level(logging.ERROR, logger="snodra"):
        await partner.produce({"jobId": "bad", "status": "poison", "secret": "s3cr3t"})
        await partner.produce({"jobId": "j5", "status": "done"})
        await eventually(lambda: partner.acked == ["0@0", "0@1"], within=5.0)

    assert handlers.calls == ["bad", "bad", "bad", "j5"], "three attempts for the poison record, then the next one"
    assert handlers.seen == ["j5"]
    assert translate.calls == 4
    assert await store.dead_letters.count() == 0, "never a dead letter"
    assert not await store.processed.exists("processor:default:printer:0:0")
    given_up = [r.getMessage() for r in caplog.records if "Giving up" in r.getMessage()]
    assert len(given_up) == 1
    assert "printer" in given_up[0]
    assert f"{TOPIC}-0@0" in given_up[0]
    assert "3 attempts" in given_up[0]
    assert "s3cr3t" not in caplog.text, "the payload is never logged"
    assert partner.subscribes == 1, "the source never stopped"


async def test_a_failing_translator_is_retried_then_skipped(hub: Any) -> None:
    _application, store, partner, translate, handlers = await _app(hub, max_attempts=3)

    await partner.produce({"jobId": "bad", "status": "boom"})
    await partner.produce({"jobId": "j6", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0", "0@1"], within=5.0)

    assert translate.calls == 4, "three attempts for the bad record, one for the next"
    first, second, third = translate.records[:3]
    assert first is not second, "a fresh record for every attempt"
    assert second is not third
    assert first.headers is not second.headers
    assert first == second == third
    assert handlers.seen == ["j6"]
    assert await _replies(store, "bad") is None


async def test_an_invalid_message_is_skipped_at_once(hub: Any) -> None:
    _application, store, partner, translate, handlers = await _app(hub, max_attempts=3)

    await partner.produce({"jobId": "bad", "status": "garbled"})
    await partner.produce({"jobId": "j7", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0", "0@1"], within=5.0)

    assert translate.calls == 2, "a DecodeError is not retried"
    assert handlers.seen == ["j7"]
    assert await store.dead_letters.count() == 0


async def test_a_reserved_source_name_is_refused(hub: Any) -> None:
    app = new_app(hub, store=MemoryStore(), outbox_enabled=False)
    partner = PartnerTopic(MemoryEventStore(segments=1))

    for name in ("processor", "saga", "ingress", "failed", "failed:x", "ingress:partner"):
        with pytest.raises(ValueError, match=f"'{name}'.*reserved"):
            app.external_source(name, partner)
    for blank in ("", "  "):
        with pytest.raises(ValueError, match="source"):
            app.external_source(blank, partner)
    assert partner.subscribes == 0


async def test_a_source_name_is_registered_once(hub: Any) -> None:
    app = new_app(hub, store=MemoryStore(), outbox_enabled=False)
    partner = PartnerTopic(MemoryEventStore(segments=1))
    app.external_source("printer", partner)(Translator())

    with pytest.raises(ValueError, match=r"'printer'.*twice"):
        app.external_source("printer", PartnerTopic(MemoryEventStore(segments=1)))
    named = PartnerTopic(MemoryEventStore(segments=1))
    named.name = "carrier"  # type: ignore[attr-defined]
    with pytest.raises(ValueError, match=r"'printer2'.*'carrier'"):
        app.external_source("printer2", named)
    app.external_source("carrier", named)(Translator())
    with pytest.raises(TypeError, match="provider"):
        app.external_source("courier", object())  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="translator"):
        app.external_source("courier", partner)("not a function")  # type: ignore[arg-type]


async def test_a_source_needs_a_message_store_and_is_registered_before_start(hub: Any) -> None:
    app = new_app(hub, outbox_enabled=False)
    app.external_source("printer", PartnerTopic(MemoryEventStore(segments=1)))(Translator())
    with pytest.raises(ConfigurationError, match=r"'printer'.*message store"):
        await app.start()

    started = new_app(hub, store=MemoryStore(), outbox_enabled=False)
    await started.start()
    with pytest.raises(RegistrationClosed, match="printer"):
        started.external_source("printer", PartnerTopic(MemoryEventStore(segments=1)))


async def test_the_handlers_see_the_dedupe_id_the_source_and_no_identity(hub: Any) -> None:
    _application, _store, partner, _translate, handlers = await _app(hub)

    await partner.produce(
        {"jobId": "j8", "status": "done"},
        headers={
            "x-partner": "acme",
            "correlationId": "c-9",
            "userId": "alice",
            "Authorization": "Bearer partner-token",
            "snodra-schema-version": "7",
            "source": "spoofed",
        },
    )
    await eventually(lambda: partner.acked == ["0@0"], within=5.0)

    info = handlers.infos[0]
    assert info.id == "printer:0:0"
    assert info.type == "ek.Replied"
    assert info.correlation_id == "c-9"
    assert info.headers["id"] == "printer:0:0"
    assert info.headers["source"] == "printer"
    assert info.headers["type"] == "ek.Replied"
    assert info.headers["snodra-schema-version"] == "1", "the version of the class it was translated into"
    assert info.headers["x-partner"] == "acme"
    assert "userId" not in info.headers
    assert "Authorization" not in info.headers
    assert handlers.callers == [None]


async def test_a_failed_subscription_is_joined_again(hub: Any, caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="snodra"):
        _application, _store, partner, _translate, handlers = await _app(hub)
        partner.fail_next = 2

        await partner.produce({"jobId": "j9", "status": "done"})
        await eventually(lambda: partner.acked == ["0@0"], within=5.0)

    assert partner.subscribes == 3
    assert handlers.seen == ["j9"]
    # The subscription's own account of the failure is logged before it is joined again.
    assert sum("the broker refused the fetch" in r.getMessage() for r in caplog.records) == 2


class _Fatal(BaseException):
    """Not an Exception: nothing the reader retries."""


async def test_a_reader_ended_by_a_base_exception_stays_stopped(hub: Any) -> None:
    def fatal(record: ExternalRecord) -> TranslatedEvent | None:
        raise _Fatal("out of luck")

    app, _store, partner, _translate, handlers = await _app(hub, translator=fatal)

    await partner.produce({"jobId": "j10", "status": "done"})
    await eventually(lambda: app.stopped_sources == frozenset({"printer"}), within=5.0)

    assert partner.acked == []
    assert handlers.seen == []
    await asyncio.sleep(0.1)
    assert partner.subscribes == 1, "not subscribed again"
    assert partner.closed == 1


async def test_a_stop_during_the_retry_backoff_leaves_the_record_unacknowledged(hub: Any) -> None:
    app, _store, partner, _translate, handlers = await _app(
        hub, sagas=False, timings=replace(FAST, event_handler_backoff=30.0)
    )

    await partner.produce({"jobId": "bad", "status": "poison"})
    await eventually(lambda: handlers.calls == ["bad"], within=5.0)
    await app.shutdown(2.0)

    assert partner.acked == [], "stopped while waiting to retry: read again by the next reader"
    assert partner.closed == 1
    assert handlers.calls == ["bad"]


async def test_an_async_translator_is_refused_at_registration(hub: Any) -> None:
    app = new_app(hub, store=MemoryStore(), outbox_enabled=False)
    partner = PartnerTopic(MemoryEventStore(segments=1))

    async def translate(record: ExternalRecord) -> TranslatedEvent | None:
        return None

    class AsyncTranslator:
        async def __call__(self, record: ExternalRecord) -> TranslatedEvent | None:
            return None

    with pytest.raises(TypeError, match="plain function"):
        app.external_source("printer", partner)(translate)  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="plain function"):
        app.external_source("printer", partner)(AsyncTranslator())  # type: ignore[arg-type]


async def test_an_awaitable_translation_is_closed_and_named(hub: Any, caplog: pytest.LogCaptureFixture) -> None:
    made: list[Any] = []

    async def late(record: ExternalRecord) -> TranslatedEvent | None:
        return None

    def sneaky(record: ExternalRecord) -> TranslatedEvent | None:
        coroutine = late(record)
        made.append(coroutine)
        return coroutine  # type: ignore[return-value]

    with caplog.at_level(logging.ERROR, logger="snodra"):
        _application, _store, partner, _translate, handlers = await _app(hub, max_attempts=2, translator=sneaky)
        await partner.produce({"jobId": "j15", "status": "done"})
        await eventually(lambda: partner.acked == ["0@0"], within=5.0)

    assert len(made) == 2
    assert all(inspect.getcoroutinestate(c) == inspect.CORO_CLOSED for c in made), "closed, never left to warn"
    assert any("returned an awaitable" in r.getMessage() for r in caplog.records)
    assert handlers.seen == []


async def test_sources_stop_with_the_app(hub: Any) -> None:
    app, _store, partner, translate, handlers = await _app(hub)

    await partner.produce({"jobId": "j11", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0"], within=5.0)
    await app.shutdown(2.0)

    assert partner.closed == 1, "the subscription was left"
    await partner.produce({"jobId": "j12", "status": "done"})
    await asyncio.sleep(0.1)
    assert translate.calls == 1
    assert handlers.seen == ["j11"]
    assert app.stopped_sources == frozenset()


def test_the_names_are_public() -> None:
    import snodra

    for name in ("ExternalRecord", "ExternalSourceProvider", "ExternalTranslator", "TranslatedEvent"):
        assert name in snodra.__all__
    provider: ExternalSourceProvider = PartnerTopic(MemoryEventStore())
    assert provider.source == TOPIC
    record = ExternalRecord(TOPIC, None, {}, b'{"secret":1}', "0", "5")
    assert "secret" not in repr(record), "a record's repr names the payload's size, never its bytes"
    assert hash(record) == hash(ExternalRecord(TOPIC, None, MappingProxyType({"a": "b"}), b'{"secret":1}', "0", "5"))
    assert TranslatedEvent(Replied("j", "s")).dedupe_key is None


async def _idempotent_app(hub: Any, store: MemoryStore) -> tuple[App, PartnerTopic, list[str]]:
    """A source whose records reach an idempotent event handler keyed by the job."""
    app = new_app(
        hub,
        store=store,
        event_store=MemoryEventStore(),
        outbox_enabled=False,
        consumer_enabled=False,
        consumer_max_attempts=2,
        _timings=FAST,
    )
    partner = PartnerTopic(MemoryEventStore(segments=1))
    bodies: list[str] = []

    @app.idempotent_event_handler(key=lambda event, info: f"reply:{event.job_id}")
    async def print_reply(event: Replied) -> None:
        bodies.append(event.job_id)

    app.external_source("printer", partner)(Translator())
    await app.start()
    return app, partner, bodies


async def test_a_partner_record_reaches_an_idempotent_handler_once_per_key(hub: Any) -> None:
    store = MemoryStore()
    _application, partner, bodies = await _idempotent_app(hub, store)

    await partner.produce({"jobId": "j1", "status": "done"})
    await partner.produce({"jobId": "j1", "status": "done"})  # another record, the same key
    await eventually(lambda: partner.acked == ["0@0", "0@1"], within=5.0)

    assert bodies == ["j1"], "the second record found the record of the first"
    record = await store.external.find("reply:j1")
    assert record is not None
    assert record.status.value == "SUCCEEDED"


async def test_a_partner_record_whose_call_is_in_progress_is_skipped(hub: Any) -> None:
    """The documented limit: a record read again while an earlier, cancelled body's record is still in progress within
    its lease fails as in progress on every attempt and is skipped, its offset committed."""
    from snodra import ExternalCall, ExternalCallStatus
    from snodra._store import now_ms

    store = MemoryStore()
    now = now_ms()
    await store.external.insert(
        ExternalCall(
            key="reply:j1",
            status=ExternalCallStatus.IN_PROGRESS,
            attempts=1,
            updated_at_ms=now,
            lease_until_ms=now + 600_000,
            owner="a-cancelled-body",
        )
    )
    _application, partner, bodies = await _idempotent_app(hub, store)

    await partner.produce({"jobId": "j1", "status": "done"})
    await eventually(lambda: partner.acked == ["0@0"], within=5.0)

    assert bodies == [], "the body never ran"
    record = await store.external.find("reply:j1")
    assert record is not None
    assert record.status is ExternalCallStatus.IN_PROGRESS, "the outcome stays unknown"
    assert not await store.processed.exists("processor:default:printer:0:0")
