"""The Kafka event store: one record per event on the shared topic, one consumer group per processor.

On Kafka a source is a topic, a segment a partition (its number in decimal) and a position an offset
(in decimal); a subscription's name is its consumer group, ``<prefix>.<processor>``. The layout on
the wire is the one every Snodra library writes
(https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/#kafka-wire-rules):

- one record per event: the value is the JSON payload as given, the key the event key as UTF-8 bytes
  (no record key for an unkeyed event), and every header a record header whose name and value are as
  given. A reader looks a header up by its name, never by its place.
- the producer partitions a keyed record as the Java client's default partitioner does
  (:func:`snodra_kafka.offsets.partition_for`): murmur2 of the key's bytes, masked positive and taken
  modulo the partitions. An empty key is a key, hashed like any other; an unkeyed record has no
  placement rule.
- a processor reads in the consumer group ``<prefix>.<processor>`` (the prefix is the core's
  ``Settings.subscription_prefix``, the service name by default), on the classic group protocol
  with the ``range`` assignor, so it shares the group with the other official add-ons.
- the group's committed offset is the next one to read: acknowledging offset ``N`` stores ``N + 1``,
  and a new group starts at the earliest offset.
- a dead letter goes to ``<source>.dlt``.

The store declares ``replay``, ``browse``, ``lag`` and ``native-dead-letter``: this library has no event
browser, and ``browse`` is declared as the Kotlin library's capability set does, for a topic another program can
read. It never creates or changes topics: the infrastructure does, and
the broker must keep ``auto.create.topics.enable=false``; with auto-creation on, the broker would
create a missing topic on the first publish or subscription (the add-on tests pin the setting off).

Every subscription owns a Kafka consumer; :meth:`KafkaSubscription.close` flushes what was
acknowledged and leaves the group. :meth:`KafkaEventStore.close` stops the producer and does not
close the subscriptions (the caller closes them).

See https://snodra.damoreira.com/docs/library-authors/event-store-add-ons/.
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import logging
import os
import random
import ssl
from collections import deque
from collections.abc import AsyncIterator, Mapping, Sequence
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, fields
from functools import cmp_to_key
from types import MappingProxyType
from typing import Any, Final

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.abc import ConsumerRebalanceListener
from aiokafka.admin import AIOKafkaAdminClient
from aiokafka.coordinator.assignors.range import RangePartitionAssignor
from aiokafka.errors import (
    ClusterAuthorizationFailedError,
    CommitFailedError,
    ConsumerStoppedError,
    GroupIdNotFound,
    IllegalGenerationError,
    IllegalStateError,
    InvalidRequestError,
    InvalidRequiredAcksError,
    InvalidTimestampError,
    InvalidTopicError,
    KafkaError,
    MessageSizeTooLargeError,
    NonEmptyGroup,
    PolicyViolationError,
    RebalanceInProgressError,
    RecordListTooLargeError,
    RecordTooLargeError,
    TopicAuthorizationFailedError,
    UnknownMemberIdError,
    UnsupportedForMessageFormatError,
)
from aiokafka.helpers import create_ssl_context
from aiokafka.structs import ConsumerRecord, TopicPartition
from snodra import (
    Assigned,
    Capability,
    ConfigurationError,
    Delivery,
    Earliest,
    EventHeaders,
    EventStoreAdmin,
    EventStoreSubscription,
    Failed,
    Invalid,
    Latest,
    OutgoingEvent,
    Positions,
    Rejected,
    ReplayRange,
    ResetTarget,
    Revoked,
    SegmentStatus,
    SubscribersActive,
    SubscriptionEvent,
    SubscriptionSpec,
    Timestamp,
    duration_text,
    duration_text_ms,
    env,
    segment_order,
)

from snodra_kafka.offsets import (
    committed_offset,
    compare_positions,
    parse_position,
    parse_segment,
    partition_for,
    position_of,
    segment_names,
    segment_of,
)

log = logging.getLogger(__name__)

NAME: Final = "kafka"
"""The name this add-on reports as the processors' event store."""

DEFAULT_BOOTSTRAP: Final = "broker:19092"
"""The bootstrap servers when none are configured."""

BOOTSTRAP_VARIABLE: Final = "SNODRA_KAFKA_BOOTSTRAP_SERVERS"
"""The environment variable that carries the bootstrap servers."""

SECURITY_PROTOCOLS: Final = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
"""The values of ``SNODRA_KAFKA_SECURITY_PROTOCOL``."""

SASL_MECHANISMS: Final = ("PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512")
"""The values of ``SNODRA_KAFKA_SASL_MECHANISM``."""

_PROTOCOL: Final = "SNODRA_KAFKA_SECURITY_PROTOCOL"
_MECHANISM: Final = "SNODRA_KAFKA_SASL_MECHANISM"
_USERNAME: Final = "SNODRA_KAFKA_SASL_USERNAME"
_PASSWORD: Final = "SNODRA_KAFKA_SASL_PASSWORD"
_PASSWORD_FILE: Final = "SNODRA_KAFKA_SASL_PASSWORD_FILE"
_CA: Final = "SNODRA_KAFKA_TLS_CA_FILE"
_CERT: Final = "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE"
_KEY: Final = "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE"
_ADMIN_TIMEOUT: Final = "SNODRA_KAFKA_ADMIN_TIMEOUT_MS"
_STATUS_REFRESH: Final = "SNODRA_KAFKA_STATUS_REFRESH_MS"
_MAX_POLL_RECORDS: Final = "SNODRA_KAFKA_MAX_POLL_RECORDS"

_OLD_VARIABLES: Final = (env.Rename("SNODRA_KAFKA_BOOTSTRAP", BOOTSTRAP_VARIABLE),)

_SUBSET_FIELDS: Final = (
    ("security_protocol", _PROTOCOL),
    ("sasl_mechanism", _MECHANISM),
    ("sasl_username", _USERNAME),
    ("sasl_password", _PASSWORD),
    ("sasl_password_file", _PASSWORD_FILE),
    ("tls_ca_file", _CA),
    ("tls_client_cert_file", _CERT),
    ("tls_client_key_file", _KEY),
)
"""The shared security subset: :class:`KafkaConfig` field, variable."""

_CLIENT_KEYS: Final = {
    "security_protocol": ("security_protocol",),
    "sasl_mechanism": ("sasl_mechanism",),
    "sasl_username": ("sasl_plain_username",),
    "sasl_password": ("sasl_plain_password",),
    "sasl_password_file": ("sasl_plain_password",),
    "tls_ca_file": ("ssl_context",),
    "tls_client_cert_file": ("ssl_context",),
    "tls_client_key_file": ("ssl_context",),
}
"""The aiokafka arguments each subset field covers: one of them in ``client_options`` too is a clash."""

_CLIENT_PARAMETERS: Final = {
    name: frozenset(
        p
        for p, parameter in inspect.signature(client.__init__).parameters.items()
        if parameter.kind is inspect.Parameter.KEYWORD_ONLY
    )
    for name, client in (
        ("producer", AIOKafkaProducer),
        ("consumer", AIOKafkaConsumer),
        ("admin", AIOKafkaAdminClient),
    )
}
"""The keyword arguments each aiokafka client takes."""

_TOPIC_NAME_MAX: Final = 249
"""The longest Kafka topic name."""

_CLIENT_ID_LIMIT: Final = 255
"""The longest Kafka client id, in bytes."""

_TOPIC_NAME_CHARS: Final = frozenset("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789._-")
"""The characters a Kafka topic name may use."""

_CAPABILITIES: Final[frozenset[Capability]] = frozenset(
    {Capability.REPLAY, Capability.BROWSE, Capability.LAG, Capability.NATIVE_DEAD_LETTER}
)

POLL_TIMEOUT_MS: Final = 100
"""How long one poll of a subscription waits for records before the subscription looks for an
assignment change again, in milliseconds."""

HEARTBEAT_INTERVAL_MS: Final = 3000
"""The consumer's heartbeat interval, in milliseconds (a third of the default session timeout)."""

MAX_POLL_INTERVAL_MS: Final = 24 * 60 * 60 * 1000
"""The longest the consumer may go without a fetch, in milliseconds.

The core keeps calling :meth:`KafkaSubscription.next` while a subscription is paused, so a paused
processor stays a group member; the client's own bound is raised so it does not leave the group
either. A dead process is found by the session timeout, which the heartbeat task cannot miss while
it is alive.
"""

_PERMANENT_PUBLISH_ERRORS: Final[tuple[type[BaseException], ...]] = (
    RecordTooLargeError,
    MessageSizeTooLargeError,
    RecordListTooLargeError,
    InvalidTopicError,
    TopicAuthorizationFailedError,
    ClusterAuthorizationFailedError,
    InvalidRequestError,
    InvalidRequiredAcksError,
    UnsupportedForMessageFormatError,
    InvalidTimestampError,
    PolicyViolationError,
)
"""A produce failure no retry can fix: the event is rejected and the outbox relay gives it up."""


@dataclass(frozen=True, slots=True)
class KafkaConfig:
    """How the store reaches Kafka, and the add-on's own bounds.

    :meth:`from_env` reads the shared variables
    (https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on): ``bootstrap_servers``
    (``SNODRA_KAFKA_BOOTSTRAP_SERVERS``, a ``host:port`` list, ``broker:19092`` by default), ``admin_timeout`` (the
    most one admin call, commit or offset read waits, seconds; ``SNODRA_KAFKA_ADMIN_TIMEOUT_MS``, 10 s),
    ``status_refresh`` (how often a subscription refreshes the end offsets its lag is counted against, seconds;
    ``SNODRA_KAFKA_STATUS_REFRESH_MS``, 1 s) and ``max_poll_records`` (``SNODRA_KAFKA_MAX_POLL_RECORDS``, 100).

    The shared security subset sets aiokafka's arguments of every client the store makes: ``security_protocol``
    (``SNODRA_KAFKA_SECURITY_PROTOCOL``: ``PLAINTEXT``, ``SSL``, ``SASL_PLAINTEXT`` or ``SASL_SSL``), ``sasl_mechanism``
    (``SNODRA_KAFKA_SASL_MECHANISM``: ``PLAIN``, ``SCRAM-SHA-256`` or ``SCRAM-SHA-512``), ``sasl_username`` and
    ``sasl_password`` or ``sasl_password_file`` (``SNODRA_KAFKA_SASL_*``; the file wins and is read trimmed), and the
    PEM files ``tls_ca_file``, ``tls_client_cert_file`` and ``tls_client_key_file`` (``SNODRA_KAFKA_TLS_*``), built
    into one ``ssl_context``. The subset has no defaults: what is unset sets nothing. A user needs a password, the
    mechanism, and a password needs the user; a certificate needs its key and the reverse. Without a protocol, the TLS
    files ask for TLS and a user for SASL; a protocol the other settings contradict is refused.

    ``client_options`` is the pass-through: any other aiokafka keyword argument of the producer, the consumer or the
    admin client, each given to the clients that take it. An option no client takes, one the store sets itself, or one
    a subset setting covers (``ssl_context`` for the TLS files, ``sasl_plain_username`` for the user, ...) is refused,
    naming both. ``client_id``, ``request_timeout_ms`` and ``session_timeout_ms`` are this library's own options. A
    printed config shows no password and no option value. Every refusal of the configuration (from :meth:`from_env`
    or the constructor) is :class:`~snodra.ConfigurationError`, a ``ValueError``, naming its variable or field.
    """

    bootstrap_servers: str = DEFAULT_BOOTSTRAP
    client_id: str = "snodra-messaging"
    request_timeout_ms: int = 30_000
    session_timeout_ms: int = 10_000
    max_poll_records: int = 100
    status_refresh: float = 1.0
    admin_timeout: float = 10.0
    security_protocol: str | None = None
    sasl_mechanism: str | None = None
    sasl_username: str | None = None
    sasl_password: str | None = None
    sasl_password_file: str | None = None
    tls_ca_file: str | None = None
    tls_client_cert_file: str | None = None
    tls_client_key_file: str | None = None
    client_options: Mapping[str, Any] = field(default_factory=dict, hash=False)

    def __post_init__(self) -> None:
        if not self.bootstrap_servers.strip():
            raise ConfigurationError("the Kafka bootstrap servers are empty")
        if not self.client_id.strip():
            raise ConfigurationError("the Kafka client id is empty")
        if len(self.client_id.encode()) > _CLIENT_ID_LIMIT:
            raise ConfigurationError(f"the Kafka client id is longer than {_CLIENT_ID_LIMIT} bytes")
        if self.request_timeout_ms < 1:
            raise ConfigurationError(
                f"the Kafka request timeout must be at least {duration_text_ms(1)}, got "
                f"{duration_text_ms(self.request_timeout_ms)}"
            )
        if self.session_timeout_ms < 1:
            raise ConfigurationError(
                f"the Kafka session timeout must be at least {duration_text_ms(1)}, got "
                f"{duration_text_ms(self.session_timeout_ms)}"
            )
        if self.request_timeout_ms <= self.session_timeout_ms:
            raise ConfigurationError(
                f"the Kafka request timeout ({duration_text_ms(self.request_timeout_ms)}) must be longer than the "
                f"session timeout ({duration_text_ms(self.session_timeout_ms)})"
            )
        heartbeat = min(HEARTBEAT_INTERVAL_MS, max(1, self.session_timeout_ms // 3))
        if heartbeat >= self.session_timeout_ms:
            raise ConfigurationError(
                f"the Kafka heartbeat interval ({duration_text_ms(heartbeat)}) must be shorter than the session "
                f"timeout ({duration_text_ms(self.session_timeout_ms)})"
            )
        if self.max_poll_records < 1:
            raise ConfigurationError(
                f"the Kafka max poll records ({_MAX_POLL_RECORDS}) must be at least 1, got {self.max_poll_records}"
            )
        if self.status_refresh <= 0:
            raise ConfigurationError(
                f"the Kafka status refresh ({_STATUS_REFRESH}) must be positive, "
                f"got {duration_text(self.status_refresh)}"
            )
        if self.admin_timeout <= 0:
            raise ConfigurationError(
                f"the Kafka admin timeout ({_ADMIN_TIMEOUT}) must be positive, got {duration_text(self.admin_timeout)}"
            )
        for name, _ in _SUBSET_FIELDS:
            value = getattr(self, name)
            if value is not None:
                value = value.strip()
                object.__setattr__(self, name, value or None)
        if self.security_protocol is not None:
            object.__setattr__(self, "security_protocol", self.security_protocol.upper())
            if self.security_protocol not in SECURITY_PROTOCOLS:
                raise ConfigurationError(
                    f"{_PROTOCOL} is {self.security_protocol!r}: one of {', '.join(SECURITY_PROTOCOLS)}"
                )
        if self.sasl_mechanism is not None:
            object.__setattr__(self, "sasl_mechanism", self.sasl_mechanism.upper())
            if self.sasl_mechanism not in SASL_MECHANISMS:
                raise ConfigurationError(
                    f"{_MECHANISM} is {self.sasl_mechanism!r}: one of {', '.join(SASL_MECHANISMS)}"
                )
        self._check_pairs()
        object.__setattr__(self, "client_options", MappingProxyType(dict(self.client_options)))
        self._check_client_options()
        self._check_protocol()

    def _check_pairs(self) -> None:
        user = self.sasl_username is not None
        password = self.sasl_password is not None or self.sasl_password_file is not None
        if user and not password:
            raise ConfigurationError(
                f"{_USERNAME} is set but neither {_PASSWORD} nor {_PASSWORD_FILE} is: a SASL user needs its password"
            )
        if password and not user:
            which = _PASSWORD_FILE if self.sasl_password is None else _PASSWORD
            raise ConfigurationError(f"{which} is set but {_USERNAME} is not: a SASL password needs its user")
        if user and self.sasl_mechanism is None:
            raise ConfigurationError(
                f"{_USERNAME} is set but {_MECHANISM} is not: name the mechanism ({', '.join(SASL_MECHANISMS)})"
            )
        if self.tls_client_cert_file is not None and self.tls_client_key_file is None:
            raise ConfigurationError(f"{_CERT} is set but {_KEY} is not: a client certificate needs its key")
        if self.tls_client_key_file is not None and self.tls_client_cert_file is None:
            raise ConfigurationError(f"{_KEY} is set but {_CERT} is not: a client key needs its certificate")

    def _check_client_options(self) -> None:
        fixed = set(self._fixed_settings())
        every = frozenset().union(*_CLIENT_PARAMETERS.values())
        clashes: list[str] = []
        for key in self.client_options:
            if key in fixed or key in ("group_id", "loop"):
                raise ConfigurationError(f"the Kafka client option {key!r} cannot be set: the store sets it")
            if key not in every:
                raise ConfigurationError(f"the Kafka client option {key!r} is not an option of any aiokafka client")
            for name, variable in _SUBSET_FIELDS:
                if getattr(self, name) is not None and key in _CLIENT_KEYS[name]:
                    clashes.append(f"{variable} and the client option {key} are both set")
        if clashes:
            raise ConfigurationError("; ".join(dict.fromkeys(clashes)) + ": set each client setting once")

    def _check_protocol(self) -> None:
        protocol = self.security_protocol
        if protocol is None:
            return
        tls_files = self.tls_ca_file is not None or self.tls_client_cert_file is not None
        if tls_files and protocol not in ("SSL", "SASL_SSL"):
            raise ConfigurationError(f"{_PROTOCOL}={protocol} has no TLS, but {_CA} or {_CERT} is set")
        if self.sasl_username is not None and not protocol.startswith("SASL_"):
            raise ConfigurationError(f"{_PROTOCOL}={protocol} has no SASL, but {_USERNAME} is set")

    def __repr__(self) -> str:
        shown = []
        for f in fields(self):
            value = getattr(self, f.name)
            if f.name == "sasl_password" and value is not None:
                shown.append("sasl_password=<hidden>")
            elif f.name == "client_options":
                shown.append(f"client_options={sorted(value)!r}")
            else:
                shown.append(f"{f.name}={value!r}")
        return f"KafkaConfig({', '.join(shown)})"

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None, **overrides: Any) -> KafkaConfig:
        """The configuration from the shared variables of ``environ`` (the process environment by default):
        ``SNODRA_KAFKA_BOOTSTRAP_SERVERS``, the security subset ``SNODRA_KAFKA_SECURITY_PROTOCOL``,
        ``SNODRA_KAFKA_SASL_*`` and ``SNODRA_KAFKA_TLS_*``, ``SNODRA_KAFKA_ADMIN_TIMEOUT_MS``,
        ``SNODRA_KAFKA_STATUS_REFRESH_MS`` (both also in their unit form) and ``SNODRA_KAFKA_MAX_POLL_RECORDS``.
        ``overrides`` (fields, ``client_options`` included) win over the environment. A blank variable is unset; the old
        ``SNODRA_KAFKA_BOOTSTRAP`` is refused naming its replacement; a value that does not read fails with
        :class:`~snodra.ConfigurationError` naming its variable, as do the constructor's own checks."""
        environ = os.environ if environ is None else environ
        env.refuse_old_names(environ, _OLD_VARIABLES)
        values: dict[str, Any] = {}
        if (v := env.value(environ, BOOTSTRAP_VARIABLE)) is not None:
            values["bootstrap_servers"] = v
        for name, variable in _SUBSET_FIELDS:
            text = env.value(environ, variable)
            if text is not None:
                values[name] = text
        for name, variable in (("admin_timeout", _ADMIN_TIMEOUT), ("status_refresh", _STATUS_REFRESH)):
            if (d := env.read_duration(environ, variable)) is not None:
                if d.seconds <= 0:
                    raise ConfigurationError(f"{d.variable} must be positive, got {d.text}")
                values[name] = d.seconds
        if (n := env.integer(environ, _MAX_POLL_RECORDS, minimum=1)) is not None:
            values["max_poll_records"] = n
        return cls(**(values | overrides))

    def _protocol(self) -> str | None:
        """The protocol the subset sets: its own, else what the TLS files and the user ask for; None when the subset
        sets none (the client's default, or the pass-through's)."""
        if self.security_protocol is not None:
            return self.security_protocol
        if "security_protocol" in self.client_options:
            return None
        tls = self.tls_ca_file is not None or self.tls_client_cert_file is not None
        sasl = self.sasl_username is not None
        if tls and sasl:
            return "SASL_SSL"
        if tls:
            return "SSL"
        if sasl:
            return "SASL_PLAINTEXT"
        return None

    def security_settings(self) -> dict[str, Any]:
        """The aiokafka arguments of the security subset: the files are read here (the password file trimmed, the PEM
        files into one ``ssl_context``), so one that cannot be used is :class:`~snodra.ConfigurationError` naming its
        variable."""
        out: dict[str, Any] = {}
        protocol = self._protocol()
        if protocol is not None:
            out["security_protocol"] = protocol
        if self.sasl_mechanism is not None:
            out["sasl_mechanism"] = self.sasl_mechanism
        if self.sasl_username is not None:
            out["sasl_plain_username"] = self.sasl_username
            out["sasl_plain_password"] = self._password()
        if self.tls_ca_file is not None or self.tls_client_cert_file is not None:
            out["ssl_context"] = self._ssl_context()
        return out

    def _password(self) -> str:
        path = self.sasl_password_file
        if path is None:
            return self.sasl_password or ""
        try:
            with open(path, encoding="utf-8") as handle:
                content = handle.read().strip()
        except (OSError, UnicodeDecodeError) as error:
            raise ConfigurationError(f"{_PASSWORD_FILE} {path} cannot be read: {type(error).__name__}") from None
        if not content:
            raise ConfigurationError(f"{_PASSWORD_FILE} {path} is empty: it must hold the password")
        return content

    def _ssl_context(self) -> ssl.SSLContext:
        try:
            context: ssl.SSLContext = create_ssl_context(cafile=self.tls_ca_file)
        except (OSError, ssl.SSLError) as error:
            raise ConfigurationError(f"{_CA} {self.tls_ca_file} cannot be used as a CA: {error}") from None
        context.minimum_version = ssl.TLSVersion.TLSv1_2
        if self.tls_client_cert_file is not None:
            try:
                context.load_cert_chain(self.tls_client_cert_file, self.tls_client_key_file)
            except (OSError, ssl.SSLError) as error:
                raise ConfigurationError(
                    f"{_CERT} {self.tls_client_cert_file} and {_KEY} {self.tls_client_key_file} are not a certificate "
                    f"and its key: {error}"
                ) from None
        return context

    def _fixed_settings(self) -> dict[str, Any]:
        """Every setting the store fixes on its clients."""
        return (
            self._producer_fixed()
            | self._consumer_fixed("snodra")
            | {"bootstrap_servers": self.bootstrap_servers, "client_id": "", "request_timeout_ms": 0}
        )

    def _with_options(self, client: str, settings: dict[str, Any]) -> dict[str, Any]:
        taken = _CLIENT_PARAMETERS[client]
        options = {key: value for key, value in self.client_options.items() if key in taken}
        return settings | self.security_settings() | options

    def _producer_fixed(self) -> dict[str, Any]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "request_timeout_ms": self.request_timeout_ms,
            "acks": "all",
            "client_id": self.client_id,
            "enable_idempotence": True,
            "partitioner": _partitioner,
        }

    def producer_settings(self) -> dict[str, Any]:
        """The :class:`aiokafka.AIOKafkaProducer` settings: the store's own, the security subset and the client
        options the producer takes."""
        return self._with_options("producer", self._producer_fixed())

    def _consumer_fixed(self, client_id: str) -> dict[str, Any]:
        return {
            "bootstrap_servers": self.bootstrap_servers,
            "client_id": client_id,
            "request_timeout_ms": self.request_timeout_ms,
            "session_timeout_ms": self.session_timeout_ms,
            "heartbeat_interval_ms": min(HEARTBEAT_INTERVAL_MS, max(1, self.session_timeout_ms // 3)),
            "max_poll_interval_ms": MAX_POLL_INTERVAL_MS,
            "max_poll_records": self.max_poll_records,
            "consumer_timeout_ms": POLL_TIMEOUT_MS,
            "auto_offset_reset": "earliest",
            "enable_auto_commit": False,
            # The classic group protocol is aiokafka's only one; the range assignor is the one the
            # other official add-ons share, and aiokafka's default is round-robin.
            "partition_assignment_strategy": (RangePartitionAssignor,),
        }

    def consumer_settings(self, client_id: str) -> dict[str, Any]:
        """The :class:`aiokafka.AIOKafkaConsumer` settings a subscription uses: the store's own, the security subset
        and the client options the consumer takes."""
        return self._with_options("consumer", self._consumer_fixed(client_id))

    def admin_settings(self, client_id: str) -> dict[str, Any]:
        """The :class:`aiokafka.admin.AIOKafkaAdminClient` settings the admin uses."""
        fixed = {
            "bootstrap_servers": self.bootstrap_servers,
            "client_id": client_id,
            "request_timeout_ms": self.request_timeout_ms,
        }
        return self._with_options("admin", fixed)


def _partitioner(key: bytes | None, all_partitions: list[int], available: list[int]) -> int:
    """The producer's partitioner: the Java client's default for a keyed record (murmur2, masked
    positive, modulo the partitions). An unkeyed record goes to an available partition chosen at
    random; the wire rules leave its placement to the store, and it is not a key, so no order is
    owed."""
    if key is None:
        return random.choice(available or all_partitions)
    return partition_for(key, len(all_partitions))


class KafkaEventStore:
    """The Kafka event store: one producer shared by every publish; every subscription and every
    :meth:`admin` call opens its own consumer when it needs one."""

    def __init__(self, config: KafkaConfig | None = None) -> None:
        self._config = config if config is not None else KafkaConfig.from_env()
        self._config.security_settings()  # a file that cannot be used fails here, at startup
        self._producer: AIOKafkaProducer | None = None
        self._producer_lock = asyncio.Lock()
        self._closed = False
        self._instances = 0

    @property
    def config(self) -> KafkaConfig:
        """The configuration the store was opened with."""
        return self._config

    @property
    def name(self) -> str:
        return NAME

    @property
    def capabilities(self) -> frozenset[Capability]:
        return _CAPABILITIES

    def supports(self, capability: Capability) -> bool:
        return capability in _CAPABILITIES

    async def publish(self, event: OutgoingEvent) -> None:
        """Appends ``event`` to the topic named by its source and returns once the broker
        acknowledged it. A blank source or a non-canonical position is :class:`~snodra.Invalid`; a name no
        Kafka topic can have, an oversized record or a refused authorization is :class:`~snodra.Rejected`;
        an unknown topic (it may appear later) and any other failure is :class:`~snodra.Failed`."""
        if not event.source:
            raise Invalid("the event has no source")
        if not _valid_topic_name(event.source):
            raise Rejected(f"the topic {event.source!r} cannot exist")
        try:
            headers = record_headers(event.headers)
            key = None if event.key is None else event.key.encode()
        except UnicodeEncodeError as error:  # a header or key that is not UTF-8 text can never be written
            raise Rejected(f"kafka: {error}") from error
        producer = await self._producing()
        try:
            await producer.send_and_wait(event.source, value=event.payload, key=key, headers=headers)
        except asyncio.CancelledError:
            raise
        except _PERMANENT_PUBLISH_ERRORS as error:
            raise Rejected(f"kafka: {error}") from error
        except Exception as error:
            raise Failed(f"kafka: {error}") from error

    async def subscribe(self, spec: SubscriptionSpec) -> EventStoreSubscription:
        """Joins ``spec`` as one more instance: a consumer of the group ``spec.name`` reading the
        topic ``spec.source``. The consumer connects and subscribes before the call returns; the
        group joins in the background, so the first :meth:`~snodra.EventStoreSubscription.next`
        waits for the assignment (an empty one included) instead of ``subscribe`` waiting for it."""
        if not spec.name or not spec.source:
            raise Invalid("a subscription needs a name and a source")
        if not _valid_topic_name(spec.source):
            raise Invalid(f"the topic {spec.source!r} cannot exist")
        self._instances += 1
        subscription = KafkaSubscription(self._config, spec, self._client_id(spec, self._instances))
        try:
            await subscription.start()
        except asyncio.CancelledError:
            await subscription._stop_without_commit()
            raise
        except Exception as error:
            await subscription._stop_without_commit()
            raise Failed(f"kafka: the subscription {spec.name!r} could not join: {error}") from error
        return subscription

    def admin(self, spec: SubscriptionSpec) -> EventStoreAdmin:
        """The reset side of ``spec``: the store declares ``replay``, so it is always there."""
        if not spec.name or not spec.source:
            raise Invalid("a subscription needs a name and a source")
        if not _valid_topic_name(spec.source):
            raise Invalid(f"the topic {spec.source!r} cannot exist")
        return KafkaAdmin(self._config, spec)

    def compare(self, a: str, b: str) -> int:
        """Positions as canonical offsets by value; text that is not an offset is refused as invalid."""
        return compare_positions(a, b)

    async def close(self) -> None:
        """Stops the producer. The subscriptions are the caller's to close; this call is idempotent."""
        if self._closed:
            return
        self._closed = True
        async with self._producer_lock:
            producer, self._producer = self._producer, None
            if producer is not None:
                with contextlib.suppress(Exception):
                    await producer.stop()

    async def _producing(self) -> AIOKafkaProducer:
        if self._closed:
            raise Failed("kafka: the event store is closed")
        async with self._producer_lock:
            if self._closed:
                raise Failed("kafka: the event store is closed")
            if self._producer is None:
                producer = AIOKafkaProducer(**self._config.producer_settings())
                try:
                    await producer.start()
                except asyncio.CancelledError:
                    with contextlib.suppress(Exception):
                        await producer.stop()
                    raise
                except Exception as error:
                    with contextlib.suppress(Exception):
                        await producer.stop()
                    raise Failed(f"kafka: the producer could not start: {error}") from error
                self._producer = producer
            return self._producer

    def _client_id(self, spec: SubscriptionSpec, instance: int) -> str:
        client_id = f"{self._config.client_id}-{spec.name}-{instance}"
        encoded = client_id.encode()
        if len(encoded) > _CLIENT_ID_LIMIT:
            client_id = encoded[:_CLIENT_ID_LIMIT].decode("utf-8", "ignore")
        return client_id


def record_headers(headers: Mapping[str, str]) -> list[tuple[str, bytes]]:
    """The record's headers: the other headers sorted by name, then ``type``, ``id``, ``timestamp``
    and ``source``.

    The wire rules say the official libraries do not agree on the order and a reader looks a header
    up by its name, never by its place; this add-on writes the reference add-on's deterministic
    order.
    """
    trailing = (EventHeaders.TYPE, EventHeaders.ID, EventHeaders.TIMESTAMP, EventHeaders.SOURCE)
    names = sorted(name for name in headers if name not in trailing)
    names.extend(name for name in trailing if name in headers)
    record: list[tuple[str, bytes]] = []
    for name in names:
        name.encode()  # a header name is UTF-8 text too; a lone surrogate is rejected by publish
        record.append((name, headers[name].encode()))
    return record


def delivered_headers(record: ConsumerRecord) -> dict[str, str]:
    """The record's headers, by name (a repeated name keeps its last value, as the contract keeps one
    value per name)."""
    headers: dict[str, str] = {}
    for name, value in record.headers or ():
        headers[name] = "" if value is None else value.decode("utf-8", "replace")
    return headers


def _delivery(record: ConsumerRecord) -> Delivery:
    key = None if record.key is None else record.key.decode("utf-8", "replace")
    timestamp = record.timestamp
    return Delivery(
        segment=segment_of(record.partition),
        position=position_of(record.offset),
        key=key,
        headers=delivered_headers(record),
        payload=record.value or b"",
        timestamp_ms=0 if timestamp is None or timestamp < 0 else timestamp,
    )


class KafkaSubscription(ConsumerRebalanceListener):  # type: ignore[misc]  # aiokafka has no type stubs
    """One instance's subscription of a processor: a consumer of the group, its assignment and the
    records it fetched but did not hand out yet."""

    def __init__(self, config: KafkaConfig, spec: SubscriptionSpec, client_id: str) -> None:
        self._config = config
        self._spec = spec
        self._group = spec.name
        self._source = spec.source
        self._consumer: AIOKafkaConsumer | None = None
        self._started = False
        self._closed = False
        self._paused = False
        self._assigned: set[int] = set()
        self._changes: list[SubscriptionEvent] = []
        self._pending: deque[ConsumerRecord] = deque()
        self._positions: dict[int, int] = {}
        self._acked: dict[int, int] = {}
        self._rewind: dict[int, int] = {}
        self._committed: dict[int, int] = {}
        self._ends: dict[int, int] = {}
        self._error: str | None = None
        self._refresh: asyncio.Task[None] | None = None
        self._refresh_wake = asyncio.Event()
        self._client_id = client_id

    async def start(self) -> None:
        """Creates the consumer, connects it and subscribes. The group joins in the background; the
        first :meth:`next` waits for its assignment (an empty one included)."""
        consumer = AIOKafkaConsumer(**self._consumer_settings(), group_id=self._group)
        self._consumer = consumer
        try:
            await consumer.start()
            self._subscribe_consumer(consumer)
        except BaseException:
            await self._stop_consumer()
            raise
        self._started = True
        self._refresh = asyncio.create_task(self._refresh_loop(), name=f"snodra:kafka:{self._spec.name}")

    def _consumer_settings(self) -> dict[str, Any]:
        """The consumer's settings: the configuration's (an external source's subscription changes them)."""
        return self._config.consumer_settings(self._client_id)

    def _subscribe_consumer(self, consumer: AIOKafkaConsumer) -> None:
        """Subscribes the started consumer to the source, with this subscription as its rebalance listener."""
        consumer.subscribe(topics=[self._source], listener=self)

    async def next(self) -> SubscriptionEvent:
        """The next assignment change or delivery; waits for one.

        A paused subscription keeps polling: it never hands a delivery out, but the poll keeps it a
        group member and an assignment change still comes through.
        """
        while True:
            if self._closed:
                raise Failed(f"the subscription {self._spec.name!r} is closed")
            if self._changes:
                return self._changes.pop(0)
            if not self._paused and self._pending:
                record = self._pending.popleft()
                delivery = self._take(record)
                if delivery is not None:
                    return delivery
                continue
            consumer = self._consumer
            if consumer is None:
                raise Failed(f"the subscription {self._spec.name!r} is closed")
            try:
                records = await consumer.getmany(timeout_ms=POLL_TIMEOUT_MS, max_records=self._config.max_poll_records)
            except asyncio.CancelledError:
                raise
            except ConsumerStoppedError as error:
                self._closed = True
                raise Failed(f"kafka: the subscription {self._spec.name!r} was stopped") from error
            except Exception as error:
                self._error = f"kafka: {error}"
                raise Failed(f"kafka: {error}") from error
            self._absorb(records)

    async def ack(self, segment: str, position: str) -> None:
        """Acknowledges the delivery at ``position`` and every earlier one: the group commits the
        offset after it. An acknowledgement of a segment this subscription no longer holds is
        dropped; a position at or past the partition's head is invalid."""
        partition = parse_segment(segment)
        offset = parse_position(position)
        if self._closed:
            raise Failed(f"the subscription {self._spec.name!r} is closed")
        if partition not in self._assigned:
            return
        self._below_head(partition, offset)
        next_offset = committed_offset(position)
        if self._acked.get(partition, 0) >= next_offset:
            return
        consumer = self._consumer
        if consumer is None:
            return
        try:
            async with asyncio.timeout(self._config.admin_timeout):
                await consumer.commit({TopicPartition(self._source, partition): next_offset})
        except IllegalStateError:
            return  # revoked meanwhile: the record comes again to the segment's next holder
        except asyncio.CancelledError:
            raise
        except TimeoutError as error:
            raise Failed(
                f"kafka: the acknowledgement was not committed within {duration_text(self._config.admin_timeout)}"
            ) from error
        except CommitFailedError as error:
            raise Failed(f"kafka: the group refused the acknowledgement: {error}") from error
        except Exception as error:
            raise Failed(f"kafka: {error}") from error
        self._acked[partition] = next_offset

    async def redeliver(self, segment: str, position: str) -> None:
        """Hands the delivery at ``position`` and the segment's later records out again. A
        redelivery only moves back: the next position itself changes nothing, one ahead of it is
        :class:`~snodra.Invalid`, and so is one at or past the partition's head."""
        partition = parse_segment(segment)
        offset = parse_position(position)
        if self._closed:
            raise Failed(f"the subscription {self._spec.name!r} is closed")
        if partition not in self._assigned:
            return
        self._below_head(partition, offset)
        delivered = self._positions.get(partition)
        if delivered is not None and offset > delivered:
            raise Invalid(
                f"position {offset} is ahead of the next position {delivered} of partition {partition}: "
                "a redelivery only moves back"
            )
        if delivered is None or offset == delivered:
            return
        self._rewind[partition] = offset
        self._positions[partition] = offset
        self._seek(partition, offset)

    def _below_head(self, partition: int, offset: int) -> None:
        """:class:`~snodra.Invalid` at or past the partition's head as far as it is known (unknown refuses nothing)."""
        head = self._head(partition)
        delivered = self._positions.get(partition)
        if head is None and delivered is None:
            return
        known = max(head if head is not None else 0, delivered if delivered is not None else 0)
        if offset >= known:
            raise Invalid(f"position {offset} is at or past the head {known} of partition {partition}")

    def pause(self) -> None:
        """Stops delivering without losing the place; an assignment change still comes through."""
        if self._paused:
            return
        self._paused = True
        self._pause_assigned()

    def resume(self) -> None:
        """Delivers again from where the pause stopped."""
        if not self._paused:
            return
        self._paused = False
        consumer = self._consumer
        if consumer is None or not self._assigned:
            return
        with contextlib.suppress(Exception):
            consumer.resume(*_topic_partitions(self._source, sorted(self._assigned)))

    def segments(self) -> list[SegmentStatus]:
        """The assigned segments, in :func:`snodra.segment_order`, with their positions,
        committed offsets, heads and lag as last known; never blocking."""
        if self._closed:
            return []
        statuses: list[SegmentStatus] = []
        for partition in sorted(self._assigned):
            committed = self._committed_position(partition)
            position = self._positions.get(partition)
            if position is None:
                position = committed
            head = self._head(partition)
            base = committed if committed is not None else position
            lag = None if head is None or base is None else max(0, head - base)
            statuses.append(
                SegmentStatus(
                    segment=segment_of(partition),
                    position=None if position is None else position_of(position),
                    committed=None if committed is None else position_of(committed),
                    head=None if head is None else position_of(head),
                    lag=lag,
                )
            )
        statuses.sort(key=cmp_to_key(lambda a, b: segment_order(a.segment, b.segment)))
        return statuses

    def take_error(self) -> str | None:
        """The latest trouble the subscription recovered from by itself, and clears it."""
        error, self._error = self._error, None
        return error

    async def close(self) -> None:
        """Leaves the group after flushing what was acknowledged. Idempotent."""
        if self._closed:
            return
        self._closed = True
        await self._stop_refresh()
        consumer = self._consumer
        if consumer is None or not self._started:
            return
        self._started = False
        commits = {
            TopicPartition(self._source, partition): offset
            for partition, offset in self._acked.items()
            if partition in self._assigned
        }
        try:
            if commits:
                try:
                    async with asyncio.timeout(self._config.admin_timeout):
                        await consumer.commit(commits)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    log.warning("the acknowledged offsets of %s were not committed: %s", self._spec.name, error)
                    self._error = f"kafka: the acknowledged offsets were not committed: {error}"
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()

    async def _stop_without_commit(self) -> None:
        """Stops a subscription whose start failed: nothing was acknowledged, so nothing is flushed."""
        if self._closed:
            return
        self._closed = True
        await self._stop_refresh()
        await self._stop_consumer()

    async def _crash(self) -> None:
        """Abandons the subscription as a crashed process would: nothing is flushed (the add-on's tests
        use it to prove that unacknowledged records come again)."""
        self._closed = True
        await self._stop_refresh()
        await self._stop_consumer()

    async def _stop_consumer(self) -> None:
        self._started = False
        consumer, self._consumer = self._consumer, None
        if consumer is not None:
            with contextlib.suppress(Exception):
                await consumer.stop()

    async def _stop_refresh(self) -> None:
        refresh, self._refresh = self._refresh, None
        if refresh is None:
            return
        refresh.cancel()
        try:
            await refresh
        except asyncio.CancelledError:
            pass
        except Exception as error:
            log.debug("the status refresher of %s stopped: %s", self._spec.name, error)

    def on_partitions_revoked(self, revoked: Sequence[TopicPartition]) -> None:
        """aiokafka's rebalance callback: the segments are gone, their unacknowledged records with
        them."""
        partitions = sorted(tp.partition for tp in revoked if tp.topic == self._source)
        if not partitions:
            return  # an empty revocation is not an assignment change
        lost = set(partitions)
        for partition in partitions:
            self._assigned.discard(partition)
            self._positions.pop(partition, None)
            self._acked.pop(partition, None)
            self._rewind.pop(partition, None)
            self._committed.pop(partition, None)
            self._ends.pop(partition, None)
        self._pending = deque(record for record in self._pending if record.partition not in lost)
        self._changes.append(Revoked(segment_names(partitions)))

    def on_partitions_assigned(self, assigned: Sequence[TopicPartition]) -> None:
        """aiokafka's rebalance callback: every assignment, an empty one included, closes the
        change; a segment assigned while paused is paused at once."""
        partitions = sorted(tp.partition for tp in assigned if tp.topic == self._source)
        self._assigned.update(partitions)
        if self._paused and partitions:
            with contextlib.suppress(Exception):
                self._consumer.pause(*_topic_partitions(self._source, partitions))  # type: ignore[union-attr]
        self._changes.append(Assigned(segment_names(partitions)))
        self._refresh_wake.set()

    def _pause_assigned(self) -> None:
        consumer = self._consumer
        if consumer is None or not self._assigned:
            return
        with contextlib.suppress(Exception):
            consumer.pause(*_topic_partitions(self._source, sorted(self._assigned)))

    def _absorb(self, records: Mapping[TopicPartition, Sequence[ConsumerRecord]]) -> None:
        for topic_partition, batch in records.items():
            if topic_partition.topic != self._source or topic_partition.partition not in self._assigned:
                continue
            self._pending.extend(batch)

    def _take(self, record: ConsumerRecord) -> Delivery | None:
        partition = record.partition
        if partition not in self._assigned:
            return None
        target = self._rewind.get(partition)
        if target is not None:
            if record.offset < target:
                return None  # fetched before the seek took effect
            if record.offset > target:
                self._seek(partition, target)  # an old fetch overtook the sought record
                return None
            del self._rewind[partition]
        if self._paused:
            self._pending.appendleft(record)
            return None
        delivered = self._positions.get(partition)
        if delivered is not None and record.offset < delivered:
            return None  # a duplicate from an old fetch
        self._positions[partition] = record.offset + 1
        return _delivery(record)

    def _seek(self, partition: int, offset: int) -> None:
        self._pending = deque(record for record in self._pending if record.partition != partition)
        consumer = self._consumer
        if consumer is None:
            return
        try:
            consumer.seek(TopicPartition(self._source, partition), offset)
        except IllegalStateError:
            return
        except KafkaError as error:
            raise Failed(f"kafka: the seek to {partition}/{offset} failed: {error}") from error

    def _committed_position(self, partition: int) -> int | None:
        own = self._acked.get(partition)
        broker = self._committed.get(partition)
        if own is None:
            return broker
        if broker is None:
            return own
        return max(own, broker)

    def _head(self, partition: int) -> int | None:
        """The segment's head: the greater of the refreshed end-offset cache and the client's
        highwater. While a subscription is paused the client's highwater stops moving, so the
        refreshed cache is what keeps the head and the lag honest."""
        cached = self._ends.get(partition)
        consumer = self._consumer
        highwater = getattr(consumer, "highwater", None) if consumer is not None else None
        if callable(highwater):
            try:
                value = highwater(TopicPartition(self._source, partition))
            except (AssertionError, IllegalStateError):
                value = None
            except KafkaError as error:
                raise Failed(f"kafka: the head of {partition} was not read: {error}") from error
            if value is not None:
                head = int(value)
                return head if cached is None else max(head, cached)
        return cached

    async def _refresh_loop(self) -> None:
        while not self._closed:
            try:
                async with asyncio.timeout(self._config.status_refresh):
                    await self._refresh_wake.wait()
            except TimeoutError:
                pass
            except asyncio.CancelledError:
                raise
            self._refresh_wake.clear()
            if self._closed:
                return
            partitions = sorted(self._assigned)
            if not partitions:
                continue
            try:
                await self._refresh_once(partitions)
            except asyncio.CancelledError:
                raise
            except Exception as error:  # a status refresh never ends the subscription
                self._error = f"kafka: the subscription status was not refreshed: {error}"

    async def _refresh_once(self, partitions: Sequence[int]) -> None:
        consumer = self._consumer
        if consumer is None:
            return
        topic_partitions = _topic_partitions(self._source, partitions)
        try:
            async with asyncio.timeout(self._config.admin_timeout):
                ends = await consumer.end_offsets(topic_partitions)
        except asyncio.CancelledError:
            raise
        except TimeoutError:
            self._error = f"kafka: the end offsets were not read within {duration_text(self._config.admin_timeout)}"
            return
        except Exception as error:
            self._error = f"kafka: the end offsets were not read: {error}"
            return
        for topic_partition, offset in ends.items():
            self._ends[topic_partition.partition] = offset
        for topic_partition in topic_partitions:
            try:
                async with asyncio.timeout(self._config.admin_timeout):
                    committed = await consumer.committed(topic_partition)
            except asyncio.CancelledError:
                raise
            except TimeoutError:
                self._error = (
                    f"kafka: the committed offsets were not read within {duration_text(self._config.admin_timeout)}"
                )
                continue
            except Exception as error:
                self._error = f"kafka: the committed offsets were not read: {error}"
                continue
            if committed is not None and topic_partition.partition in self._assigned:
                self._committed[topic_partition.partition] = committed


class KafkaAdmin:
    """The reset side of one subscription's group (capability ``replay``): every call opens the
    clients it needs, does its blocking work off the event loop and closes them again."""

    def __init__(self, config: KafkaConfig, spec: SubscriptionSpec) -> None:
        self._config = config
        self._spec = spec
        self._source = spec.source
        self._group = spec.name
        self._instances = 0

    async def members(self) -> list[str]:
        """The group's instances, by client id; empty when the group does not exist or has none."""
        try:
            async with asyncio.timeout(self._config.admin_timeout):
                async with self._admin() as admin:
                    return await self._members_of(admin)
        except TimeoutError as error:
            raise Failed(f"kafka: the members of {self._group!r} were not read in time") from error
        except KafkaError as error:
            raise Failed(f"kafka: the members of {self._group!r} were not read: {error}") from error

    async def plan(self, target: ResetTarget) -> list[ReplayRange]:
        """Where ``target`` moves each partition, from the topic's offsets and the group's committed
        ones, without moving anything."""
        try:
            async with asyncio.timeout(self._config.admin_timeout):
                async with self._admin() as admin, self._consumer() as consumer:
                    partitions = await self._partitions(admin)
                    topic_partitions = _topic_partitions(self._source, partitions)
                    moves = await self._targets(consumer, partitions, topic_partitions, target)
                    committed = await self._committed_of(admin, topic_partitions)
        except TimeoutError as error:
            raise Failed(f"kafka: the plan of {self._group!r} was not read in time") from error
        except KafkaError as error:
            raise Failed(f"kafka: the plan of {self._group!r} was not read: {error}") from error
        ranges = [
            ReplayRange(
                source=self._source,
                segment=segment_of(partition),
                start=position_of(offset),
                until="" if partition not in committed else position_of(committed[partition]),
            )
            for partition, offset in moves.items()
        ]
        ranges.sort(key=cmp_to_key(lambda a, b: segment_order(a.segment, b.segment)))
        return ranges

    async def apply(self, ranges: Sequence[ReplayRange]) -> None:
        """Moves each range's segment's committed position to its ``start``, all or nothing; refused
        with :class:`~snodra.SubscribersActive` while an instance reads the group.

        Every range is validated before the one offset commit; a client-side validation failure
        moves nothing. Kafka answers the commit per partition, so a broker-side per-partition
        failure after another partition was accepted is reported as :class:`~snodra.Failed` and not
        rolled back."""
        if not ranges:
            return
        try:
            async with asyncio.timeout(self._config.admin_timeout):
                async with self._admin() as admin, self._consumer() as consumer:
                    partitions = await self._partitions(admin)
                    topic_partitions = _topic_partitions(self._source, partitions)
                    ends = await consumer.end_offsets(topic_partitions)
                    moves = self._moves(ranges, partitions, ends)
                    members = await self._members_of(admin)
                    if members:
                        raise SubscribersActive(members)
                    if not moves:
                        return
                    consumer.assign(list(moves))
                    try:
                        await consumer.commit({partition: offset for partition, offset in moves.items()})
                    except (
                        CommitFailedError,
                        IllegalGenerationError,
                        RebalanceInProgressError,
                        UnknownMemberIdError,
                        NonEmptyGroup,
                    ) as error:
                        raise SubscribersActive(
                            [f"Kafka refused the offsets of group {self._group}: {error}"]
                        ) from error
                    except asyncio.CancelledError:
                        raise
                    except Exception as error:
                        raise Failed(f"kafka: the offsets of {self._group!r} were not committed: {error}") from error
        except TimeoutError as error:
            raise Failed(f"kafka: the reset of {self._group!r} was not applied in time") from error
        except KafkaError as error:
            raise Failed(f"kafka: the reset of {self._group!r} was not applied: {error}") from error

    @asynccontextmanager
    async def _admin(self) -> AsyncIterator[AIOKafkaAdminClient]:
        self._instances += 1
        client = AIOKafkaAdminClient(**self._config.admin_settings(f"{self._config.client_id}-admin-{self._instances}"))
        try:
            await client.start()
        except BaseException:
            with contextlib.suppress(Exception):
                await client.close()
            raise
        try:
            yield client
        finally:
            with contextlib.suppress(Exception):
                await client.close()

    @asynccontextmanager
    async def _consumer(self) -> AsyncIterator[AIOKafkaConsumer]:
        self._instances += 1
        consumer = AIOKafkaConsumer(
            **self._config.consumer_settings(f"{self._config.client_id}-reset-{self._instances}"),
            group_id=self._group,
        )
        try:
            await consumer.start()
        except BaseException:
            with contextlib.suppress(Exception):
                await consumer.stop()
            raise
        try:
            yield consumer
        finally:
            with contextlib.suppress(Exception):
                await consumer.stop()

    async def _members_of(self, admin: AIOKafkaAdminClient) -> list[str]:
        try:
            responses = await admin.describe_consumer_groups([self._group])
        except GroupIdNotFound:
            return []
        except KafkaError as error:
            raise Failed(f"kafka: the group {self._group!r} was not described: {error}") from error
        members: list[str] = []
        for response in responses:
            for group in response.to_object().get("groups", ()):
                if group["group"] != self._group:
                    continue
                if group["error_code"] == GroupIdNotFound.errno:
                    continue
                if group["error_code"]:
                    raise Failed(f"kafka: the group {self._group!r} was not described: error {group['error_code']}")
                for member in group["members"]:
                    identity = member["client_id"] or member["member_id"]
                    if identity:
                        members.append(identity)
        return members

    async def _partitions(self, admin: AIOKafkaAdminClient) -> list[int]:
        try:
            topics = await admin.describe_topics([self._source])
        except KafkaError as error:
            raise Failed(f"kafka: the topic {self._source!r} was not described: {error}") from error
        for topic in topics:
            if topic.get("topic") != self._source:
                continue
            if topic.get("error_code"):
                raise Invalid(f"the topic {self._source!r} does not exist")
            metadata = topic.get("partitions", ())
            unavailable = [partition for partition in metadata if partition.get("error_code")]
            if unavailable:
                raise Failed(
                    f"kafka: the topic {self._source!r} has unavailable partition(s): "
                    + ", ".join(str(partition["partition"]) for partition in unavailable)
                )
            partitions = sorted(partition["partition"] for partition in metadata)
            if partitions:
                return partitions
            raise Invalid(f"the topic {self._source!r} has no partitions")
        raise Invalid(f"the topic {self._source!r} does not exist")

    async def _committed_of(self, admin: AIOKafkaAdminClient, partitions: Sequence[TopicPartition]) -> dict[int, int]:
        try:
            listed = await admin.list_consumer_group_offsets(self._group, partitions=list(partitions))
        except GroupIdNotFound:
            return {}
        except KafkaError as error:
            raise Failed(f"kafka: the committed offsets of {self._group!r} were not read: {error}") from error
        committed: dict[int, int] = {}
        for topic_partition, metadata in listed.items():
            if metadata.offset >= 0:
                committed[topic_partition.partition] = metadata.offset
        return committed

    async def _targets(
        self,
        consumer: AIOKafkaConsumer,
        partitions: Sequence[int],
        topic_partitions: Sequence[TopicPartition],
        target: ResetTarget,
    ) -> dict[int, int]:
        if isinstance(target, Earliest):
            offsets = await consumer.beginning_offsets(topic_partitions)
            return _checked_offsets(offsets, partitions, self._source, "start")
        if isinstance(target, Latest):
            offsets = await consumer.end_offsets(topic_partitions)
            return _checked_offsets(offsets, partitions, self._source, "end")
        if isinstance(target, Timestamp):
            found = await consumer.offsets_for_times(
                {topic_partition: target.timestamp_ms for topic_partition in topic_partitions}
            )
            ends = await consumer.end_offsets(topic_partitions)
            moves: dict[int, int] = {}
            for topic_partition in topic_partitions:
                found_at = found.get(topic_partition)
                if found_at is not None and found_at.offset >= 0:
                    moves[topic_partition.partition] = found_at.offset
                else:
                    moves[topic_partition.partition] = _end_of(ends, self._source, topic_partition.partition)
            return moves
        if isinstance(target, Positions):
            if not target.positions:
                raise Invalid("the target lists no segment")
            ends = await consumer.end_offsets(topic_partitions)
            known = set(partitions)
            moves = {}
            for segment, position in target.positions:
                partition = parse_segment(segment)
                if partition not in known:
                    raise Invalid(f"the topic {self._source!r} has no partition {segment}")
                offset = parse_position(position)
                end = _end_of(ends, self._source, partition)
                if offset > end:
                    raise Invalid(f"position {offset} is past the head {end} of segment {partition}")
                if partition in moves:
                    raise Invalid(f"partition {partition} is given twice")
                moves[partition] = offset
            return moves
        raise Invalid(f"unknown reset target {target!r}")

    def _moves(
        self,
        ranges: Sequence[ReplayRange],
        partitions: Sequence[int],
        ends: Mapping[TopicPartition, int],
    ) -> dict[TopicPartition, int]:
        known = set(partitions)
        moves: dict[TopicPartition, int] = {}
        for replay_range in ranges:
            if replay_range.source != self._source:
                raise Invalid(f"a range of {replay_range.source!r} for the subscription of {self._source!r}")
            partition = parse_segment(replay_range.segment)
            if partition not in known:
                raise Invalid(f"the topic {self._source!r} has no partition {replay_range.segment}")
            offset = parse_position(replay_range.start)
            end = _end_of(ends, self._source, partition)
            if offset > end:
                raise Invalid(f"position {offset} is past the head {end} of segment {partition}")
            topic_partition = TopicPartition(self._source, partition)
            if topic_partition in moves:
                raise Invalid(f"segment {partition} is moved twice")
            moves[topic_partition] = offset
        return moves


def _end_of(ends: Mapping[TopicPartition, int], source: str, partition: int) -> int:
    """The end offset of one partition, or :class:`~snodra.Failed` when the client did not have it."""
    end = ends.get(TopicPartition(source, partition))
    if end is None:
        raise Failed(f"kafka: the end offset of {source}/{partition} is unknown")
    return int(end)


def _valid_topic_name(name: str) -> bool:
    """Whether ``name`` is a topic Kafka can have: 1 to 249 characters from ``[A-Za-z0-9._-]``, and
    neither ``.`` nor ``..``. A name like this that does not exist yet is still a valid topic."""
    return (
        0 < len(name) <= _TOPIC_NAME_MAX and name not in {".", ".."} and all(char in _TOPIC_NAME_CHARS for char in name)
    )


def _topic_partitions(source: str, partitions: Sequence[int]) -> list[TopicPartition]:
    return [TopicPartition(source, partition) for partition in partitions]


def _checked_offsets(
    offsets: Mapping[TopicPartition, int], partitions: Sequence[int], source: str, what: str
) -> dict[int, int]:
    moves: dict[int, int] = {}
    for partition in partitions:
        offset = offsets.get(TopicPartition(source, partition))
        if offset is None:
            raise Failed(f"kafka: the topic {source!r} has no {what} offset for partition {partition}")
        moves[partition] = offset
    return moves


CAPABILITIES: Final[frozenset[Capability]] = _CAPABILITIES
"""What the store offers: ``replay``, ``browse``, ``lag`` and ``native-dead-letter``."""

__all__ = [
    "BOOTSTRAP_VARIABLE",
    "CAPABILITIES",
    "DEFAULT_BOOTSTRAP",
    "NAME",
    "SASL_MECHANISMS",
    "SECURITY_PROTOCOLS",
    "KafkaAdmin",
    "KafkaConfig",
    "KafkaEventStore",
    "KafkaSubscription",
    "delivered_headers",
    "record_headers",
]
