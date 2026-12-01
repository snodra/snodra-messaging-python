"""A partner's Kafka topic as an external source of :class:`snodra.App` (``app.external_source``).

The partner produces to a topic of its own, with its own keys, headers and values; the source reads it in a consumer
group of the service's, ``<service>.external.<name>`` by default, exactly as a processor's subscription reads the
events topic: the partition in decimal is the segment and the offset in decimal the position, a new group starts at
the earliest offset (or the latest, :attr:`ExternalSourceConfig.auto_offset_reset`), and the group commits an offset
(the next one to read) only after the core applied, ignored or gave up the record. The translation, the retries and the
dedupe id (``<name>:<partition>:<offset>`` unless the translator gives a key) are the core's.

The source never creates the partner's topic, whatever the partner's broker allows: its consumers ask for the topic's
metadata with automatic topic creation off.
"""

from __future__ import annotations

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import Any, Final, Literal

import aiokafka.client
from aiokafka.protocol.metadata import MetadataRequest
from snodra import EventStoreSubscription, Failed, Invalid, SubscriptionEvent, SubscriptionSpec

from snodra_kafka.kafka import _CLIENT_ID_LIMIT, KafkaConfig, KafkaSubscription, _valid_topic_name

_NO_TOPIC_CREATION: ContextVar[bool] = ContextVar("snodra_kafka_no_topic_creation", default=False)
"""Set while a partner source's consumer works, and inherited by the tasks the consumer starts: its metadata requests
then ask the broker not to create a missing topic."""


class _MetadataRequest(MetadataRequest):  # type: ignore[misc]  # aiokafka has no type stubs
    """aiokafka's metadata request, with automatic topic creation off for a partner source's consumer (aiokafka offers
    no setting for it: its client always allows it). Every other client keeps aiokafka's request as it is."""

    def __init__(self, topics: list[str] | None = None, allow_auto_topic_creation: bool | None = None) -> None:
        if allow_auto_topic_creation is None and _NO_TOPIC_CREATION.get():
            allow_auto_topic_creation = False
        super().__init__(topics, allow_auto_topic_creation)


if aiokafka.client.MetadataRequest is MetadataRequest:
    aiokafka.client.MetadataRequest = _MetadataRequest

_OFFSET_RESETS: Final = ("earliest", "latest")
"""Where a new consumer group of a partner source starts: the earliest offset (the default) or the latest."""


@dataclass(frozen=True, slots=True)
class ExternalSourceConfig:
    """One partner topic: ``topic`` (required), the consumer group ``group_id`` (``None``:
    ``<service>.external.<name>``), the partner's cluster ``bootstrap_servers`` (``None``: the event store's, the
    given :class:`KafkaConfig`'s or ``SNODRA_KAFKA_BOOTSTRAP``), and ``auto_offset_reset``, where a group with no
    committed offset starts: ``earliest`` (every record the topic still has) or ``latest`` (only the records produced
    after it joined). A group that committed an offset resumes after it either way."""

    topic: str
    group_id: str | None = None
    bootstrap_servers: str | None = None
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"

    def __post_init__(self) -> None:
        if not self.topic.strip():
            raise Invalid("the topic of an external Kafka source must not be blank")
        if not _valid_topic_name(self.topic):
            raise Invalid(f"the topic {self.topic!r} of an external Kafka source cannot exist")
        if self.group_id is not None and not self.group_id.strip():
            raise Invalid("the group id of an external Kafka source must not be blank (None takes the default)")
        if self.bootstrap_servers is not None and not self.bootstrap_servers.strip():
            raise Invalid(
                "the bootstrap servers of an external Kafka source must not be blank (None takes the default)"
            )
        if self.auto_offset_reset not in _OFFSET_RESETS:
            raise Invalid(
                "the auto_offset_reset of an external Kafka source is earliest or latest, "
                f"not {self.auto_offset_reset!r}"
            )


class _PartnerSubscription(KafkaSubscription):
    """A subscription over a partner's topic: the event store's, starting where the source says and never creating
    the topic."""

    def __init__(self, config: KafkaConfig, spec: SubscriptionSpec, client_id: str, auto_offset_reset: str) -> None:
        super().__init__(config, spec, client_id)
        self._auto_offset_reset = auto_offset_reset

    def _consumer_settings(self) -> dict[str, Any]:
        return super()._consumer_settings() | {"auto_offset_reset": self._auto_offset_reset}

    async def start(self) -> None:
        token = _NO_TOPIC_CREATION.set(True)  # the consumer's own tasks, started here, keep it
        try:
            await super().start()
        finally:
            _NO_TOPIC_CREATION.reset(token)

    async def next(self) -> SubscriptionEvent:
        token = _NO_TOPIC_CREATION.set(True)
        try:
            return await super().next()
        finally:
            _NO_TOPIC_CREATION.reset(token)

    async def ack(self, segment: str, position: str) -> None:
        token = _NO_TOPIC_CREATION.set(True)
        try:
            await super().ack(segment, position)
        finally:
            _NO_TOPIC_CREATION.reset(token)

    async def close(self) -> None:
        token = _NO_TOPIC_CREATION.set(True)
        try:
            await super().close()
        finally:
            _NO_TOPIC_CREATION.reset(token)


class KafkaExternalSource:
    """A partner's Kafka topic, read by the core as the external source ``name`` of ``service``: an
    :class:`snodra.ExternalSourceProvider`.

    ``kafka`` is the client configuration (the event store's, :meth:`KafkaConfig.from_env` by default); the source
    takes it with ``config.bootstrap_servers`` over its servers when that is set. Every :meth:`subscribe` joins the
    group with one consumer of its own: ``config.auto_offset_reset`` (``earliest`` by default) for a new group, no
    auto-commit, the classic group protocol with the ``range`` assignor, as the event store's subscriptions.

    It never creates the partner's topic: its consumers ask for metadata with automatic topic creation off, whatever
    the partner's broker allows. A missing topic is read once it exists.

    Raises :class:`snodra.Invalid` for a blank ``name`` or ``service``. ``name`` is the name the source is registered
    under (``app.external_source(name, source)``), which refuses another name and the reserved ones.
    """

    def __init__(
        self, name: str, service: str, config: ExternalSourceConfig, *, kafka: KafkaConfig | None = None
    ) -> None:
        if not name.strip():
            raise Invalid("an external Kafka source needs a name")
        if not service.strip():
            raise Invalid(f"the external Kafka source {name!r} needs the service's name for its consumer group")
        base = kafka if kafka is not None else KafkaConfig.from_env()
        self._name = name
        self._topic = config.topic
        self._group = config.group_id if config.group_id is not None else f"{service}.external.{name}"
        self._config = (
            base if config.bootstrap_servers is None else replace(base, bootstrap_servers=config.bootstrap_servers)
        )
        self._auto_offset_reset = config.auto_offset_reset
        self._instances = 0

    @property
    def name(self) -> str:
        """The source's name."""
        return self._name

    @property
    def source(self) -> str:
        """The partner's topic."""
        return self._topic

    @property
    def subscription(self) -> str:
        """The consumer group the source reads in."""
        return self._group

    @property
    def config(self) -> KafkaConfig:
        """The client configuration the source's consumers use."""
        return self._config

    @property
    def auto_offset_reset(self) -> str:
        """Where a new consumer group of the source starts: ``earliest`` or ``latest``."""
        return self._auto_offset_reset

    def consumer_settings(self) -> dict[str, Any]:
        """The settings of the source's consumers (without the client id and the group, which each one adds)."""
        settings = self._config.consumer_settings("")
        settings.pop("client_id")
        return settings | {"auto_offset_reset": self._auto_offset_reset}

    async def subscribe(self) -> EventStoreSubscription:
        """Joins the group as one more instance: a consumer of the group reading the partner's topic. The consumer
        connects and subscribes before the call returns; the group joins in the background. Raises
        :class:`snodra.Failed` when it cannot join (the core subscribes again after a backoff)."""
        self._instances += 1
        client_id = f"{self._config.client_id}-{self._group}-{self._instances}".encode()[:_CLIENT_ID_LIMIT]
        subscription = _PartnerSubscription(
            self._config,
            SubscriptionSpec(name=self._group, source=self._topic),
            client_id.decode("utf-8", "ignore"),
            self._auto_offset_reset,
        )
        try:
            await subscription.start()
        except asyncio.CancelledError:
            await subscription._stop_without_commit()
            raise
        except Exception as error:
            await subscription._stop_without_commit()
            raise Failed(f"kafka: subscribing {self._group} to the partner topic {self._topic}: {error}") from error
        return subscription

    def __repr__(self) -> str:
        return (
            f"KafkaExternalSource(name={self._name!r}, topic={self._topic!r}, group_id={self._group!r}, "
            f"bootstrap_servers={self._config.bootstrap_servers!r}, auto_offset_reset={self._auto_offset_reset!r})"
        )


__all__ = ["ExternalSourceConfig", "KafkaExternalSource"]
