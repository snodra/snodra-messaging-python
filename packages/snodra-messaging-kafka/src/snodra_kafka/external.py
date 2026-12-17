"""A partner's Kafka topic as an external source of :class:`snodra.App` (``app.external_source``).

The partner produces to a topic of its own, with its own keys, headers and values; the source reads it in a consumer
group of the service's, ``<service>.external.<name>`` by default, exactly as a processor's subscription reads the
events topic: the partition in decimal is the segment and the offset in decimal the position, a new group starts at
the earliest offset (or the latest, :attr:`ExternalSourceConfig.auto_offset_reset`), and the group commits an offset
(the next one to read) only after the core applied, ignored or gave up the record. The translation, the retries and the
dedupe id (``<name>:<partition>:<offset>`` unless the translator gives a key) are the core's.

The source never creates the partner's topic, whatever the partner's broker allows. Its consumer subscribes by an
anchored pattern that matches the topic's name alone, so the client asks the broker for the metadata of every topic
(a request that creates none) instead of naming the topic (a request a broker with ``auto.create.topics.enable`` answers
by creating it). A topic that does not exist yet is found at the next metadata refresh, every
:attr:`ExternalSourceConfig.metadata_max_age_ms`.

A known limit: when a partition already assigned to the source loses its leader (for example, the partner deletes the
topic while the source reads it), the Kafka client may ask the broker for that topic by name, and a broker with
``auto.create.topics.enable`` on could then create the topic again.
"""

from __future__ import annotations

import asyncio
import inspect
import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any, Final, Literal

from aiokafka import AIOKafkaConsumer
from snodra import ConfigurationError, EventStoreSubscription, Failed, SubscriptionSpec, duration_text_ms

from snodra_kafka.kafka import _CLIENT_ID_LIMIT, KafkaConfig, KafkaSubscription, _valid_topic_name

_OFFSET_RESETS: Final = ("earliest", "latest")
"""Where a new consumer group of a partner source starts: the earliest offset (the default) or the latest."""

DEFAULT_METADATA_MAX_AGE_MS: Final = 30_000
"""How often a source's consumer refreshes the cluster's metadata by default, in milliseconds: the longest a topic
created after the source started goes unread."""

FIXED_OPTIONS: Final = frozenset(
    {
        *KafkaConfig()._consumer_fixed("snodra").keys(),
        "group_id",
        "metadata_max_age_ms",
        "key_deserializer",
        "value_deserializer",
        "exclude_internal_topics",
        "loop",
    }
)
"""The consumer options the source sets itself: ``consumer_options`` cannot hold them. The servers, the group and the
offset reset are the source's own settings; the timeouts and the poll bounds are the :class:`KafkaConfig`'s; the
auto-commit, the assignor, the deserializers and the topic matching are fixed."""

_CONSUMER_PARAMETERS: Final = frozenset(
    name
    for name, parameter in inspect.signature(AIOKafkaConsumer.__init__).parameters.items()
    if parameter.kind is inspect.Parameter.KEYWORD_ONLY
)
"""Every option the Kafka consumer takes (its keyword parameters)."""


@dataclass(frozen=True, slots=True)
class ExternalSourceConfig:
    """One partner topic:

    - ``topic`` (required);
    - ``group_id``, the consumer group (``None``: ``<service>.external.<name>``);
    - ``bootstrap_servers``, the partner's cluster (``None``: the given :class:`KafkaConfig`'s, by default
      ``SNODRA_KAFKA_BOOTSTRAP_SERVERS``);
    - ``auto_offset_reset``, where a group with no committed offset starts: ``earliest`` (every record the topic still
      has) or ``latest`` (only the records produced after it joined). A group that committed resumes after its offset;
    - ``metadata_max_age_ms``, how often the consumer refreshes the cluster's metadata: a topic created after the
      source started is read within about that long (30 s by default);
    - ``consumer_options``, extra options of the Kafka consumer (``aiokafka.AIOKafkaConsumer`` keyword arguments), for
      a partner's cluster that needs TLS or SASL: ``security_protocol``, ``ssl_context``, ``sasl_mechanism``,
      ``sasl_plain_username``, ``sasl_plain_password`` and the like. An option the source sets itself
      (:data:`FIXED_OPTIONS`) or one the consumer does not take is :class:`snodra.ConfigurationError`, naming it. The
      ``repr`` shows the options' names, never their values.
    """

    topic: str
    group_id: str | None = None
    bootstrap_servers: str | None = None
    auto_offset_reset: Literal["earliest", "latest"] = "earliest"
    metadata_max_age_ms: int = DEFAULT_METADATA_MAX_AGE_MS
    consumer_options: Mapping[str, Any] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not self.topic.strip():
            raise ConfigurationError("the topic of an external Kafka source must not be blank")
        if not _valid_topic_name(self.topic):
            raise ConfigurationError(f"the topic {self.topic!r} of an external Kafka source cannot exist")
        if self.group_id is not None and not self.group_id.strip():
            raise ConfigurationError(
                "the group id of an external Kafka source must not be blank (None takes the default)"
            )
        if self.bootstrap_servers is not None and not self.bootstrap_servers.strip():
            raise ConfigurationError(
                "the bootstrap servers of an external Kafka source must not be blank (None takes the default)"
            )
        if self.auto_offset_reset not in _OFFSET_RESETS:
            raise ConfigurationError(
                "the auto_offset_reset of an external Kafka source is earliest or latest, "
                f"not {self.auto_offset_reset!r}"
            )
        if isinstance(self.metadata_max_age_ms, bool) or self.metadata_max_age_ms < 1:
            shown = (
                repr(self.metadata_max_age_ms)
                if isinstance(self.metadata_max_age_ms, bool)
                else duration_text_ms(self.metadata_max_age_ms)
            )
            raise ConfigurationError(
                "the metadata_max_age_ms of an external Kafka source must be at least "
                f"{duration_text_ms(1)}, got {shown}"
            )
        for key in self.consumer_options:
            if key in FIXED_OPTIONS:
                raise ConfigurationError(
                    f"the consumer option {key!r} of the external Kafka source on {self.topic!r} cannot be set: the "
                    "source sets it (servers, group, offset reset and metadata refresh are the source's settings, the "
                    f"timeouts and poll bounds the KafkaConfig's). Fixed: {', '.join(sorted(FIXED_OPTIONS))}"
                )
            if key not in _CONSUMER_PARAMETERS:
                raise ConfigurationError(
                    f"the consumer option {key!r} of the external Kafka source on {self.topic!r} is not an option of "
                    "the Kafka consumer (aiokafka.AIOKafkaConsumer)"
                )
        object.__setattr__(self, "consumer_options", MappingProxyType(dict(self.consumer_options)))

    def __repr__(self) -> str:
        return (
            f"ExternalSourceConfig(topic={self.topic!r}, group_id={self.group_id!r}, "
            f"bootstrap_servers={self.bootstrap_servers!r}, auto_offset_reset={self.auto_offset_reset!r}, "
            f"metadata_max_age_ms={self.metadata_max_age_ms!r}, consumer_options={sorted(self.consumer_options)!r})"
        )


class _PartnerSubscription(KafkaSubscription):
    """A subscription over a partner's topic: the event store's, with the source's consumer settings, subscribed by a
    pattern that matches the topic alone (so the topic is never created)."""

    def __init__(self, config: KafkaConfig, spec: SubscriptionSpec, client_id: str, overrides: dict[str, Any]) -> None:
        super().__init__(config, spec, client_id)
        self._overrides = overrides

    def _consumer_settings(self) -> dict[str, Any]:
        return super()._consumer_settings() | self._overrides

    def _subscribe_consumer(self, consumer: AIOKafkaConsumer) -> None:
        # A pattern, not the topic's name: the client then asks for every topic's metadata, which creates no topic.
        consumer.subscribe(pattern=f"^{re.escape(self._source)}$", listener=self)


class KafkaExternalSource:
    """A partner's Kafka topic, read by the core as the external source ``name`` of ``service``: an
    :class:`snodra.ExternalSourceProvider`.

    ``kafka`` is the client configuration (the event store's, :meth:`KafkaConfig.from_env` by default); the source
    takes its servers (``config.bootstrap_servers`` over them when that is set) and its timeouts and poll bounds, never
    its security settings or client options: the partner's cluster is reached with ``config.consumer_options`` on top.
    Every :meth:`subscribe` joins the group with one consumer of its own: ``config.auto_offset_reset`` (``earliest`` by
    default) for a new group, no auto-commit, the classic group protocol with the ``range`` assignor, as the event
    store's subscriptions.

    It never creates the partner's topic, whatever the partner's broker allows (see the module). A topic that does not
    exist yet is read once it exists, found within ``config.metadata_max_age_ms``.

    Raises :class:`snodra.ConfigurationError` for a blank ``name`` or ``service``. ``name`` is the name the source is
    registered under (``app.external_source(name, source)``), which refuses another name and the reserved ones.
    """

    def __init__(
        self, name: str, service: str, config: ExternalSourceConfig, *, kafka: KafkaConfig | None = None
    ) -> None:
        if not name.strip():
            raise ConfigurationError("an external Kafka source needs a name")
        if not service.strip():
            raise ConfigurationError(
                f"the external Kafka source {name!r} needs the service's name for its consumer group"
            )
        own = kafka if kafka is not None else KafkaConfig.from_env()
        # The partner's security is the source's consumer_options: the service's own subset and pass-through are not
        # taken over, as in every official library.
        base = replace(
            own,
            security_protocol=None,
            sasl_mechanism=None,
            sasl_username=None,
            sasl_password=None,
            sasl_password_file=None,
            tls_ca_file=None,
            tls_client_cert_file=None,
            tls_client_key_file=None,
            client_options={},
        )
        self._name = name
        self._topic = config.topic
        self._group = config.group_id if config.group_id is not None else f"{service}.external.{name}"
        self._config = (
            base if config.bootstrap_servers is None else replace(base, bootstrap_servers=config.bootstrap_servers)
        )
        self._auto_offset_reset = config.auto_offset_reset
        self._overrides: dict[str, Any] = {
            **config.consumer_options,
            "auto_offset_reset": config.auto_offset_reset,
            "metadata_max_age_ms": config.metadata_max_age_ms,
        }
        self._option_names = sorted(config.consumer_options)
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
        """The settings of the source's consumers (without the client id and the group, which each one adds); they
        include the ``consumer_options`` values."""
        settings = self._config.consumer_settings("")
        settings.pop("client_id")
        return settings | self._overrides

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
            self._overrides,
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
            f"bootstrap_servers={self._config.bootstrap_servers!r}, auto_offset_reset={self._auto_offset_reset!r}, "
            f"consumer_options={self._option_names!r})"
        )


__all__ = ["DEFAULT_METADATA_MAX_AGE_MS", "FIXED_OPTIONS", "ExternalSourceConfig", "KafkaExternalSource"]
