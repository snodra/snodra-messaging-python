"""The broker the tests run against: the flavour ``SNODRA_KAFKA_TEST_FLAVOUR`` names, and a round trip on it."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.structs import TopicPartition

from .conftest import APACHE_CLUSTER_ID, FLAVOUR_IMAGES, KAFKA_IMAGE, REDPANDA_IMAGE, broker_flavour

pytestmark = pytest.mark.timeout(120)


def test_the_flavour_defaults_to_apache_and_its_pinned_image() -> None:
    assert broker_flavour({}).name == "apache"
    assert broker_flavour({}).image == KAFKA_IMAGE
    assert broker_flavour({"SNODRA_KAFKA_TEST_FLAVOUR": " "}).image == KAFKA_IMAGE
    redpanda = broker_flavour({"SNODRA_KAFKA_TEST_FLAVOUR": "redpanda"})
    assert (redpanda.name, redpanda.image) == ("redpanda", REDPANDA_IMAGE)
    other = broker_flavour({"SNODRA_KAFKA_TEST_FLAVOUR": "redpanda", "SNODRA_KAFKA_TEST_IMAGE": "registry/redpanda:x"})
    assert other.image == "registry/redpanda:x"


def test_an_unknown_flavour_fails_naming_the_known_ones() -> None:
    with pytest.raises(ValueError, match=r"SNODRA_KAFKA_TEST_FLAVOUR='kafka' is not .*apache, redpanda"):
        broker_flavour({"SNODRA_KAFKA_TEST_FLAVOUR": "kafka"})
    assert set(FLAVOUR_IMAGES) == {"apache", "redpanda"}


async def test_the_flavours_broker_runs_and_a_record_makes_the_round_trip(
    admin: AIOKafkaAdminClient, kafka_bootstrap: str, create_topic: Callable[..., Awaitable[str]]
) -> None:
    flavour = broker_flavour()
    # The cluster id tells the two apart: Apache's is the one the container is given, Redpanda names its own.
    cluster_id = str((await admin.describe_cluster())["cluster_id"])
    if flavour.name == "apache":
        assert cluster_id == APACHE_CLUSTER_ID
    else:
        assert cluster_id.startswith("redpanda."), cluster_id

    topic = await create_topic(1, prefix="round-trip")
    producer = AIOKafkaProducer(bootstrap_servers=kafka_bootstrap, acks="all", enable_idempotence=True)
    await producer.start()
    try:
        sent = await producer.send_and_wait(topic, b"payload", key=b"order-42", headers=[("id", b"round-trip-1")])
    finally:
        await producer.stop()

    consumer = AIOKafkaConsumer(bootstrap_servers=kafka_bootstrap, enable_auto_commit=False, request_timeout_ms=15_000)
    await consumer.start()
    try:
        partition = TopicPartition(topic, 0)
        consumer.assign([partition])
        await consumer.seek_to_beginning(partition)
        async with asyncio.timeout(30):
            records: list[Any] = []
            while not records:
                batches = await consumer.getmany(partition, timeout_ms=500)
                records = batches.get(partition, [])
    finally:
        await consumer.stop()
    record = records[0]
    assert (record.offset, record.key, record.value) == (sent.offset, b"order-42", b"payload")
    assert record.headers == (("id", b"round-trip-1"),)
    assert record.timestamp > 0
