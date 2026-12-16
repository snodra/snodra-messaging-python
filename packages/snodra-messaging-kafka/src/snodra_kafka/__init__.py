"""The Kafka event store add-on: the core's event-store ports on Apache Kafka.

Hand :class:`KafkaEventStore` to :class:`snodra.App` as its ``event_store``; a service that only
sends commands and queries needs none. See :mod:`snodra_kafka.kafka` for the wire layout and the
guarantees, and ``SPEC-GAPS.md`` for the choices the public specification leaves open.

:class:`KafkaExternalSource` reads a partner's own topic as an external source of the app
(``app.external_source``), whatever the service's event store is; see :mod:`snodra_kafka.external`.
"""

from snodra_kafka.external import (
    DEFAULT_METADATA_MAX_AGE_MS,
    FIXED_OPTIONS,
    ExternalSourceConfig,
    KafkaExternalSource,
)
from snodra_kafka.kafka import (
    BOOTSTRAP_VARIABLE,
    CAPABILITIES,
    DEFAULT_BOOTSTRAP,
    NAME,
    SASL_MECHANISMS,
    SECURITY_PROTOCOLS,
    KafkaAdmin,
    KafkaConfig,
    KafkaEventStore,
    KafkaSubscription,
    delivered_headers,
    record_headers,
)
from snodra_kafka.offsets import (
    MAX_OFFSET,
    MAX_PARTITION,
    committed_offset,
    compare_positions,
    murmur2,
    parse_position,
    parse_segment,
    partition_for,
    position_of,
    segment_names,
    segment_of,
)

__all__ = [
    "BOOTSTRAP_VARIABLE",
    "CAPABILITIES",
    "DEFAULT_BOOTSTRAP",
    "DEFAULT_METADATA_MAX_AGE_MS",
    "FIXED_OPTIONS",
    "MAX_OFFSET",
    "MAX_PARTITION",
    "NAME",
    "SASL_MECHANISMS",
    "SECURITY_PROTOCOLS",
    "ExternalSourceConfig",
    "KafkaAdmin",
    "KafkaConfig",
    "KafkaEventStore",
    "KafkaExternalSource",
    "KafkaSubscription",
    "committed_offset",
    "compare_positions",
    "delivered_headers",
    "murmur2",
    "parse_position",
    "parse_segment",
    "partition_for",
    "position_of",
    "record_headers",
    "segment_names",
    "segment_of",
]
