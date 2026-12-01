"""A partner's Kafka topic as an external source: its own consumer group, earliest for a new group, the offset
committed only after the record was applied or deliberately ignored.

The configuration tests need no broker; the reading test runs on the run's broker (see ``conftest.py``), with a topic of
its own, deleted afterwards.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass

import pytest
from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import TopicPartition
from fakehub import FakeHub
from snodra import (
    App,
    Assigned,
    ExternalRecord,
    ExternalSourceProvider,
    Invalid,
    MemoryEventStore,
    MemoryStore,
    Settings,
    SubscriptionSpec,
    TranslatedEvent,
    current_message,
    message_type,
)
from snodra_kafka import ExternalSourceConfig, KafkaConfig, KafkaEventStore, KafkaExternalSource

from .conftest import committed_offset, group_members, read_deliveries, wait_for, wait_for_async

pytestmark = pytest.mark.timeout(300)

CreateTopic = Callable[..., Awaitable[str]]


@message_type("ek.Replied")
@dataclass(frozen=True)
class Replied:
    job_id: str
    status: str


def test_the_group_defaults_to_the_service_and_the_source_name() -> None:
    source = KafkaExternalSource(
        "printer", "orders-service", ExternalSourceConfig(topic="partner.printer"), kafka=KafkaConfig("ours:9092")
    )
    provider: ExternalSourceProvider = source
    assert provider.source == "partner.printer"
    assert provider.subscription == "orders-service.external.printer"
    assert source.name == "printer"
    assert source.config.bootstrap_servers == "ours:9092", "the event store's servers by default"

    partner = KafkaExternalSource(
        "printer",
        "orders-service",
        ExternalSourceConfig(topic="partner.printer", group_id="orders-printer", bootstrap_servers="partner:9092"),
        kafka=KafkaConfig("ours:9092", client_id="orders"),
    )
    assert partner.subscription == "orders-printer"
    assert partner.config.bootstrap_servers == "partner:9092"
    assert partner.config.client_id == "orders", "the other settings are the given ones"


def test_the_bootstrap_servers_come_from_the_environment_without_a_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNODRA_KAFKA_BOOTSTRAP", "env-kafka:9092")
    source = KafkaExternalSource("printer", "orders-service", ExternalSourceConfig(topic="partner.printer"))
    assert source.config.bootstrap_servers == "env-kafka:9092"


def test_a_source_needs_a_name_a_service_and_a_topic_kafka_can_have() -> None:
    config = ExternalSourceConfig(topic="partner.printer")
    with pytest.raises(Invalid, match="name"):
        KafkaExternalSource(" ", "orders-service", config)
    with pytest.raises(Invalid, match="service"):
        KafkaExternalSource("printer", "", config)
    with pytest.raises(Invalid, match="topic"):
        ExternalSourceConfig(topic=" ")
    with pytest.raises(Invalid, match="topic"):
        ExternalSourceConfig(topic="no spaces allowed")
    with pytest.raises(Invalid, match="group"):
        ExternalSourceConfig(topic="partner.printer", group_id=" ")
    with pytest.raises(Invalid, match="bootstrap"):
        ExternalSourceConfig(topic="partner.printer", bootstrap_servers=" ")


def test_a_new_group_starts_at_the_earliest_offset_unless_the_source_says_latest() -> None:
    kafka = KafkaConfig("ours:9092")
    config = ExternalSourceConfig(topic="partner.printer")
    earliest = KafkaExternalSource("printer", "orders-service", config, kafka=kafka)
    assert earliest.auto_offset_reset == "earliest"
    assert earliest.consumer_settings()["auto_offset_reset"] == "earliest"
    latest = KafkaExternalSource(
        "printer",
        "orders-service",
        ExternalSourceConfig(topic="partner.printer", auto_offset_reset="latest"),
        kafka=kafka,
    )
    settings = latest.consumer_settings()
    assert settings["auto_offset_reset"] == "latest"
    assert settings["enable_auto_commit"] is False, "the offset is committed by the acknowledgement only"
    assert kafka.consumer_settings("c")["auto_offset_reset"] == "earliest", "the processors' own start is unchanged"
    with pytest.raises(Invalid, match="earliest or latest"):
        ExternalSourceConfig(topic="partner.printer", auto_offset_reset="none")  # type: ignore[arg-type]


@pytest.fixture
async def hub() -> AsyncIterator[FakeHub]:
    hub = await FakeHub.start()
    try:
        yield hub
    finally:
        await hub.stop()


async def test_a_partner_topic_is_read_from_its_own_group(
    kafka_bootstrap: str, create_topic: CreateTopic, admin: AIOKafkaAdminClient, hub: FakeHub
) -> None:
    topic = await create_topic(2, prefix="partner.printer")
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap, acks="all")
    await producer.start()
    try:
        # Produced before the service ever read the topic: a new group starts at the earliest offset.
        await producer.send_and_wait(
            topic,
            value=json.dumps({"jobId": "j1", "status": "done"}).encode(),
            key=b"job-1",
            partition=1,
            headers=[("x-partner", b"acme")],
        )
        await producer.send_and_wait(
            topic, value=json.dumps({"jobId": "skipped", "status": "ignore"}).encode(), partition=1
        )
    finally:
        await producer.stop()

    store = MemoryStore()
    app = App(
        Settings(service="orders-service", instance="i-1", hubs=(hub.address,), outbox_enabled=False),
        store=store,
        event_store=MemoryEventStore(),
    )
    records: list[ExternalRecord] = []
    seen: list[tuple[str, str]] = []

    @app.event_handler
    async def on_replied(event: Replied) -> None:
        info = current_message()
        assert info is not None
        seen.append((event.job_id, info.id))

    @app.external_source(
        "printer",
        KafkaExternalSource(
            "printer",
            "orders-service",
            ExternalSourceConfig(topic=topic),
            kafka=KafkaConfig(bootstrap_servers=kafka_bootstrap, admin_timeout=15.0),
        ),
    )
    def translate(record: ExternalRecord) -> TranslatedEvent | None:
        records.append(record)
        value = json.loads(record.payload)
        if value["status"] == "ignore":
            return None
        return TranslatedEvent(Replied(value["jobId"], value["status"]))

    group = "orders-service.external.printer"
    partition = TopicPartition(topic, 1)
    await app.start()
    try:
        await wait_for("the record was applied", lambda: seen == [("j1", "printer:1:0")], within=60.0)
        await wait_for("the ignored record was read", lambda: len(records) == 2, within=30.0)
        first, ignored = records
        assert (first.source, first.segment, first.position) == (topic, "1", "0"), "partition and offset in decimal"
        assert first.key == "job-1"
        assert first.headers == {"x-partner": "acme"}
        assert (ignored.segment, ignored.position, ignored.key) == ("1", "1", None)
        assert await store.processed.exists("processor:default:printer:1:0")
        # Both records are acknowledged: the applied one and the deliberately ignored one.
        await wait_for_async(
            "the group committed past both records",
            lambda: _committed_is(admin, group, partition, 2),
            within=30.0,
        )
        assert await group_members(admin, group), "the source is a member of its own group while it reads"
    finally:
        await app.shutdown(10.0)
    await wait_for_async("the source left its group", lambda: _no_members(admin, group), within=30.0)
    assert await committed_offset(admin, group, partition) == 2
    assert app.stopped_sources == frozenset()
    assert not [t for t in asyncio.all_tasks() if t.get_name().startswith("snodra:") and not t.done()]


async def _committed_is(admin: AIOKafkaAdminClient, group: str, partition: TopicPartition, offset: int) -> bool:
    return await committed_offset(admin, group, partition) == offset


async def _no_members(admin: AIOKafkaAdminClient, group: str) -> bool:
    return not await group_members(admin, group)


async def test_a_group_started_at_latest_skips_what_was_produced_before(
    kafka_bootstrap: str, create_topic: CreateTopic
) -> None:
    topic = await create_topic(1, prefix="partner.latest")
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap, acks="all")
    await producer.start()
    source = KafkaExternalSource(
        "latest",
        "orders-service",
        ExternalSourceConfig(topic=topic, group_id=f"orders-service.latest.{topic}", auto_offset_reset="latest"),
        kafka=KafkaConfig(bootstrap_servers=kafka_bootstrap, admin_timeout=15.0),
    )
    try:
        await producer.send_and_wait(topic, value=b'{"n":"before"}')
        subscription = await source.subscribe()
        try:
            async with asyncio.timeout(30):
                while True:
                    event = await subscription.next()
                    if isinstance(event, Assigned) and event.segments:
                        break
            # The new group's position is resolved to the head before anything else is produced.
            consumer = subscription._consumer  # type: ignore[attr-defined]
            assert await consumer.position(TopicPartition(topic, 0)) == 1
            await producer.send_and_wait(topic, value=b'{"n":"after"}')
            deliveries = await read_deliveries(subscription, 1)
            assert [d.payload for d in deliveries] == [b'{"n":"after"}']
            assert deliveries[0].position == "1"
        finally:
            await subscription.close()
    finally:
        await producer.stop()


async def test_the_partner_topic_is_never_created(kafka_auto_create_bootstrap: str) -> None:
    bootstrap = kafka_auto_create_bootstrap
    missing = f"partner.missing.{uuid.uuid4().hex}"
    control = f"snodra.events.missing.{uuid.uuid4().hex}"
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap, request_timeout_ms=15_000)
    await admin.start()
    try:
        source = KafkaExternalSource(
            "printer",
            "orders-service",
            ExternalSourceConfig(topic=missing),
            kafka=KafkaConfig(bootstrap_servers=bootstrap, admin_timeout=15.0),
        )
        subscription = await source.subscribe()
        try:
            with contextlib.suppress(TimeoutError):
                async with asyncio.timeout(5):
                    while True:
                        await subscription.next()
        finally:
            await subscription.close()
        assert missing not in await admin.list_topics(), "the partner's broker allows it, the source never asks"

        # The control: on this broker an ordinary subscription's metadata request does create a missing topic, so
        # the assertion above is not vacuous.
        store = KafkaEventStore(KafkaConfig(bootstrap_servers=bootstrap, admin_timeout=15.0))
        ordinary = await store.subscribe(SubscriptionSpec(name="orders-service.control", source=control))
        try:
            await wait_for_async("the control topic was created", lambda: _has_topic(admin, control), within=30.0)
        finally:
            await ordinary.close()
            await store.close()
    finally:
        await admin.close()


async def _has_topic(admin: AIOKafkaAdminClient, topic: str) -> bool:
    return topic in await admin.list_topics()
