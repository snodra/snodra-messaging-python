"""The settings of an :class:`snodra.App`, and how they are read from the environment."""

from __future__ import annotations

import logging
import math
import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field, replace
from types import MappingProxyType
from typing import Any, Final
from urllib.parse import urlsplit

from snodra import env as _env
from snodra._credentials import ClientCredentials, Credential, Token, TokenFile, is_token_source
from snodra._durations import duration_text, duration_text_ms
from snodra._errors import ConfigurationError
from snodra._ids import new_id
from snodra._outbox import OUTBOX_SEND_TIMEOUT
from snodra._retry import RetryPolicy
from snodra._targets import parse_targets
from snodra._tls import ClientCertificate, TLSConfig

log = logging.getLogger(__name__)

_UINT32_MAX: Final = 2**32 - 1
_INT32: Final = range(-(2**31), 2**31)
_DEFAULT_BACKOFF: Final = (0.5, 5.0)


@dataclass(frozen=True, kw_only=True)
class Settings:
    """What an :class:`snodra.App` registers as and where it connects; checked when built (:class:`ConfigurationError`
    names the field and its ``SNODRA_*`` variable). Durations are seconds."""

    service_name: str
    """``Register.service_name`` (``SNODRA_SERVICE_NAME``)."""
    instance_id: str = field(default_factory=new_id)
    """``Register.instance_id`` (``SNODRA_INSTANCE_ID``); a fresh UUID by default."""
    hub_address: tuple[str, ...] = ("static://snodra-server:7000",)
    """The hubs (``SNODRA_SERVER_ADDRESS``): ``host:port`` entries (``static://`` optional), or one
    ``dns:///name:port``."""
    hub_enabled: bool = True
    """Connect to the hubs (``SNODRA_SERVER_ENABLED``). Off: no stream is opened, every command and point query of a
    type this service handles itself (a shared query type too) is answered in-process, any other type fails as no
    handler, and a scatter-gather, stream or subscription needs a hub. Off cannot be combined with
    ``always_route_through_hub``."""
    max_concurrent_handlers: int = 256
    """Handlers run at once (``SNODRA_SERVER_MAX_CONCURRENT_HANDLERS``): ``Register.initial_permits``."""
    max_subscriptions: int = 1024
    """Subscription queries this instance serves at once (``SNODRA_SERVER_MAX_SUBSCRIPTIONS``); one beyond is ended
    ``RESOURCE_EXHAUSTED``. The hub's own default is 1024 per instance."""
    reconnect_backoff: tuple[float, float] = _DEFAULT_BACKOFF
    """The first and the longest reconnect wait (``SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS``, ``_MAX_MS``)."""
    load_factor: int = 100
    """``Register.load_factor`` (``SNODRA_SERVER_LOAD_FACTOR``); 0 reads as 100 at the hub."""
    tags: Mapping[str, str] = field(default_factory=dict)
    """``Register.tags`` (``SNODRA_SERVER_TAGS``, ``key=value,key=value``)."""
    request_timeout: float | None = None
    """The timeout of a call that chose none (``SNODRA_SERVER_REQUEST_TIMEOUT_MS``, 0 for none); without one the hub
    applies its own per type and the call waits at most 5 s for a hub."""
    retry: RetryPolicy | None = None
    """The retry policy of a call that chose none (``SNODRA_SERVER_RETRY_ENABLED`` and ``SNODRA_SERVER_RETRY_*``);
    None: no retry."""
    priorities: Mapping[str, int] = field(default_factory=dict)
    """``Request.priority`` per type, for a call that chose none (``SNODRA_SERVER_PRIORITIES``, ``type=n,type=n``)."""
    jwks_url: str | None = None
    """The issuer's signing keys (``SNODRA_JWKS_URL``, ``http://`` or ``https://``): every forwarded token is verified
    against them (RS256) before a handler is looked up. Without it no token is an identity: every caller is anonymous,
    and a handler with a guard cannot be registered. The keys are fetched without following a redirect, through the
    proxy the environment names (``https_proxy``, ``http_proxy``, ``no_proxy``)."""
    issuer: str | None = None
    """The ``iss`` a token must carry (``SNODRA_ISSUER``); required with ``jwks_url``."""
    roles_claim: str = "roles"
    """Where a token's roles are (``SNODRA_SECURITY_ROLES_CLAIM``): a dotted path to a list of texts
    (``realm_access.roles``), or ``scope`` for the space-separated scopes; blank is ``roles``."""
    forward_jwt: bool = True
    """A request sent while one is handled carries the handled request's ``authorization`` on
    (``SNODRA_SECURITY_FORWARD_JWT``)."""
    always_route_through_hub: bool = False
    """Every command and query goes through a hub, also one of a type this instance handles
    (``SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB``); by default those are answered in-process."""
    stream_credit_timeout: float = 600.0
    """The longest a streaming handler waits for a credit before it ends its stream with ``TIMEOUT``
    (``SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS``, 10 minutes by default: the hub's default maximum stream duration)."""
    status_interval: float = 5.0
    """How often every hub stream gets an ``InstanceStatus`` (``SNODRA_SERVER_STATUS_INTERVAL_MS``, at least 1 ms); an
    extra report goes out on every stream whenever the acknowledged hubs change."""
    events_source: str = "snodra.events"
    """The event store's source the service publishes its events to and its processors read
    (``SNODRA_EVENTS_SOURCE``)."""
    outbox_enabled: bool = True
    """Every instance runs the outbox relay (``SNODRA_OUTBOX_ENABLED``). Turning it off on all but one keeps the order
    per key of what one instance publishes."""
    outbox_poll_interval: float = 0.2
    """The longest wait between two claims of the outbox (``SNODRA_OUTBOX_POLL_INTERVAL_MS``)."""
    outbox_batch_size: int = 100
    """The most outbox entries one claim returns (``SNODRA_OUTBOX_BATCH_SIZE``)."""
    outbox_max_attempts: int = 10
    """Sends of one outbox entry in all before it is given up (``SNODRA_OUTBOX_MAX_ATTEMPTS``)."""
    outbox_lease: float = 120.0
    """How long a claimed outbox batch stays one relay's (``SNODRA_OUTBOX_LEASE_MS``); longer than a send (45 s)."""
    consumer_enabled: bool = True
    """Every instance reads its event processors' subscriptions (``SNODRA_EVENTS_CONSUMER_ENABLED``)."""
    consumer_max_attempts: int = 5
    """Event handler invocations per delivered record in all (``SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS``)."""
    dead_letter_mode: str = "collection"
    """Where an event processor puts a record that exhausted its attempts
    (``SNODRA_EVENTS_DEAD_LETTER_MODE``): ``collection`` (the message store's dead letters, the default),
    ``event-store`` (the event store's ``<source>.dlt``, needing the capability ``native-dead-letter``) or ``log`` (log
    it and skip)."""
    dead_letter_retention: float = 30 * 24 * 60 * 60.0
    """How long a dead letter is kept, in seconds (``SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS``, 30 days by default, at
    least 1 s): a letter's ``expire_at_ms``; the store's retention removes it."""
    subscription_prefix: str | None = None
    """The first part of every event processor's subscription name, ``<prefix>.<processor>``, ``default`` included
    (``SNODRA_EVENTS_SUBSCRIPTION_PREFIX``); None: the service name. Not blank. On Kafka the consumer group: a changed
    prefix is a new subscription, which starts from the earliest position."""
    sagas_enabled: bool = True
    """Runs the sagas, their dispatch relay and the deadline scheduler (``SNODRA_SAGAS_ENABLED``); with False a
    registered saga is not run and needs no store."""
    sagas_max_attempts: int = 5
    """Attempts of one saga event in all, for version conflicts, start-key duplicates and handler failures, before the
    event is parked (``SNODRA_SAGAS_MAX_ATTEMPTS``, at least 1; a failing handler is tried twice at most)."""
    sagas_relay_poll_interval: float = 0.5
    """How often the saga dispatch relay looks for due entries (``SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS``)."""
    sagas_relay_lease: float = 30.0
    """How long one relay holds a saga's dispatch order before another instance may take it over
    (``SNODRA_SAGAS_RELAY_LEASE_MS``). It is renewed before each entry and every third of it while a command is sent,
    so a send longer than the lease keeps it; also how long a relay reserves a failure notice it claimed."""
    sagas_relay_max_attempts: int = 10
    """Sends of one saga command in all before it fails as ``EXHAUSTED``, and deliveries of one failure notice
    (``SNODRA_SAGAS_RELAY_MAX_ATTEMPTS``, at least 1)."""
    sagas_relay_initial_backoff: float = 1.0
    """The wait before a command's second attempt, doubling per attempt (``SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS``, 0
    or more)."""
    sagas_relay_max_backoff: float = 300.0
    """The cap of that wait (``SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS``, 0 or more)."""
    sagas_relay_send_timeout: float = 60.0
    """The longest one command send is waited for; a send with no answer by then is a transient failure
    (``SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS``)."""
    deadlines_poll_interval: float = 1.0
    """How often the deadline scheduler looks for due deadlines (``SNODRA_DEADLINES_POLL_INTERVAL_MS``)."""
    deadlines_lease: float = 30.0
    """How long a claimed deadline stays the claiming instance's; an expired claim lets it fire again
    (``SNODRA_DEADLINES_LEASE_MS``)."""
    external_calls_lease: float = 300.0
    """How long an idempotent external call may stay in progress before its outcome counts as unknown
    (``SNODRA_EXTERNAL_CALLS_LEASE_MS``)."""
    store_init_schema: bool = True
    """The app prepares the message store's schema at start (``SNODRA_STORE_INIT_SCHEMA``, true by default); when
    false it checks the schema the service applies itself instead."""
    credentials: Credential | None = None
    """The instance's credential towards the hubs, for a hub whose access control asks for one: a :class:`Token`
    (``SNODRA_SERVER_TOKEN``), a :class:`TokenFile` (``SNODRA_SERVER_TOKEN_FILE``, which wins over the token), a JWT
    from :class:`ClientCredentials` (``SNODRA_SERVER_OAUTH2_*``) or from a :class:`TokenSource`. It excludes
    ``client_certificate``. Without TLS it travels unencrypted: a warning says so when the app is built."""
    tls: TLSConfig | None = None
    """TLS to every hub (``SNODRA_SERVER_TLS_ENABLED``, ``SNODRA_SERVER_TLS_CA_FILE``,
    ``SNODRA_SERVER_TLS_SERVER_NAME``); a client certificate implies it (with grpcio's bundled roots unless set)."""
    client_certificate: ClientCertificate | None = None
    """The client certificate presented to every hub (``SNODRA_SERVER_TLS_CLIENT_CERT_FILE``,
    ``SNODRA_SERVER_TLS_CLIENT_KEY_FILE``): the service's credential, excluding ``credentials``."""

    def __post_init__(self) -> None:
        if not isinstance(self.service_name, str) or not self.service_name.strip():
            raise ConfigurationError("the service name (service_name, SNODRA_SERVICE_NAME) is required")
        if not isinstance(self.instance_id, str) or not self.instance_id.strip():
            raise ConfigurationError("the instance id (instance_id, SNODRA_INSTANCE_ID) must not be empty")
        if isinstance(self.hub_address, str):
            raise ConfigurationError(
                f"hub_address (SNODRA_SERVER_ADDRESS) is a sequence of addresses, not one text: {self.hub_address!r}"
            )
        object.__setattr__(self, "hub_address", tuple(self.hub_address))
        if self.hub_enabled:
            hub_targets(self.hub_address)  # a hub-enabled service needs at least one address that parses
        if not _is_int(self.max_concurrent_handlers) or not 1 <= self.max_concurrent_handlers <= _UINT32_MAX:
            raise ConfigurationError(
                "max_concurrent_handlers (SNODRA_SERVER_MAX_CONCURRENT_HANDLERS) must be an integer from 1 to "
                f"{_UINT32_MAX}, got {self.max_concurrent_handlers!r}"
            )
        if not _is_int(self.max_subscriptions) or not 1 <= self.max_subscriptions <= _UINT32_MAX:
            raise ConfigurationError(
                f"max_subscriptions (SNODRA_SERVER_MAX_SUBSCRIPTIONS) must be an integer from 1 to {_UINT32_MAX}, "
                f"got {self.max_subscriptions!r}"
            )
        _check_backoff(self.reconnect_backoff)
        lo, hi = self.reconnect_backoff
        object.__setattr__(self, "reconnect_backoff", (float(lo), float(hi)))
        if not _is_int(self.load_factor) or not 0 <= self.load_factor <= _UINT32_MAX:
            raise ConfigurationError(
                f"load_factor (SNODRA_SERVER_LOAD_FACTOR) must be an integer from 0 to {_UINT32_MAX}, "
                f"got {self.load_factor!r}"
            )
        for k, v in self.tags.items():
            if not isinstance(k, str) or not k.strip() or not isinstance(v, str):
                raise ConfigurationError(f"tags (SNODRA_SERVER_TAGS): {k!r}={v!r} is not a non-empty name and a text")
        object.__setattr__(self, "tags", MappingProxyType(dict(self.tags)))
        timeout = self.request_timeout
        if timeout is not None and (not _is_number(timeout) or not math.isfinite(timeout) or timeout <= 0):
            raise ConfigurationError(
                "request_timeout (SNODRA_SERVER_REQUEST_TIMEOUT_MS) must be a positive number of seconds or None, "
                f"got {_show_duration(timeout)}"
            )
        if self.retry is not None and not isinstance(self.retry, RetryPolicy):
            raise ConfigurationError(f"retry (SNODRA_SERVER_RETRY_*) must be a RetryPolicy or None, got {self.retry!r}")
        for k, n in self.priorities.items():
            if not isinstance(k, str) or not k.strip() or not _is_int(n) or n not in _INT32:
                raise ConfigurationError(
                    f"priorities (SNODRA_SERVER_PRIORITIES): {k!r}={n!r} is not a type name and a 32-bit integer"
                )
        object.__setattr__(self, "priorities", MappingProxyType(dict(self.priorities)))
        credit = self.stream_credit_timeout
        if not _is_number(credit) or not math.isfinite(credit) or credit <= 0:
            raise ConfigurationError(
                "stream_credit_timeout (SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS) must be a positive number of seconds, "
                f"got {_show_duration(credit)}"
            )
        status = self.status_interval
        if not _is_number(status) or not math.isfinite(status) or status <= 0:
            raise ConfigurationError(
                "status_interval (SNODRA_SERVER_STATUS_INTERVAL_MS) must be a positive number of seconds, "
                f"got {_show_duration(status)}"
            )
        self._check_events()
        self._check_sagas()
        self._check_identity()
        self._check_credentials()
        for name, variable in (
            ("hub_enabled", "SNODRA_SERVER_ENABLED"),
            ("forward_jwt", "SNODRA_SECURITY_FORWARD_JWT"),
            ("always_route_through_hub", "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB"),
        ):
            if not isinstance(getattr(self, name), bool):
                raise ConfigurationError(f"{name} ({variable}) must be True or False, got {getattr(self, name)!r}")
        if not self.hub_enabled and self.always_route_through_hub:
            raise ConfigurationError(
                "hub_enabled (SNODRA_SERVER_ENABLED) is false and always_route_through_hub "
                "(SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB) is true: a service without a hub cannot route every "
                "request through one, so turn one of them off"
            )

    def _check_events(self) -> None:
        source = self.events_source
        if not isinstance(source, str) or not source.strip():
            raise ConfigurationError("events_source (SNODRA_EVENTS_SOURCE) must not be empty")
        object.__setattr__(self, "events_source", source.strip())
        for name, variable in (
            ("outbox_enabled", "SNODRA_OUTBOX_ENABLED"),
            ("consumer_enabled", "SNODRA_EVENTS_CONSUMER_ENABLED"),
            ("store_init_schema", "SNODRA_STORE_INIT_SCHEMA"),
        ):
            if not isinstance(getattr(self, name), bool):
                raise ConfigurationError(f"{name} ({variable}) must be True or False, got {getattr(self, name)!r}")
        for name, variable in (
            ("outbox_batch_size", "SNODRA_OUTBOX_BATCH_SIZE"),
            ("outbox_max_attempts", "SNODRA_OUTBOX_MAX_ATTEMPTS"),
            ("consumer_max_attempts", "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS"),
        ):
            value = getattr(self, name)
            if not _is_int(value) or value < 1:
                raise ConfigurationError(f"{name} ({variable}) must be a positive integer, got {value!r}")
        for name, variable in (
            ("outbox_poll_interval", "SNODRA_OUTBOX_POLL_INTERVAL_MS"),
            ("outbox_lease", "SNODRA_OUTBOX_LEASE_MS"),
        ):
            value = getattr(self, name)
            if not _is_number(value) or not math.isfinite(value) or value <= 0:
                raise ConfigurationError(
                    f"{name} ({variable}) must be a positive number of seconds, got {_show_duration(value)}"
                )
        if self.dead_letter_mode not in ("collection", "event-store", "log"):
            raise ConfigurationError(
                "dead_letter_mode (SNODRA_EVENTS_DEAD_LETTER_MODE) must be collection, event-store or log, "
                f"got {self.dead_letter_mode!r}"
            )
        retention = self.dead_letter_retention
        if not _is_number(retention) or not math.isfinite(retention) or retention < 1:
            raise ConfigurationError(
                "dead_letter_retention (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS) must be at least "
                f"{duration_text(1.0)}, got {_show_duration(retention)}"
            )
        if self.outbox_lease <= OUTBOX_SEND_TIMEOUT:
            raise ConfigurationError(
                f"outbox_lease (SNODRA_OUTBOX_LEASE_MS) must be longer than a send "
                f"({duration_text(OUTBOX_SEND_TIMEOUT)}), got {duration_text(self.outbox_lease)}"
            )

    def _check_sagas(self) -> None:
        prefix = self.subscription_prefix
        if prefix is not None:
            if not isinstance(prefix, str) or not prefix.strip():
                raise ConfigurationError(
                    "subscription_prefix (SNODRA_EVENTS_SUBSCRIPTION_PREFIX) must be a text that is not blank, or None "
                    f"for the service name, got {prefix!r}"
                )
            object.__setattr__(self, "subscription_prefix", prefix.strip())
        if not isinstance(self.sagas_enabled, bool):
            raise ConfigurationError(
                f"sagas_enabled (SNODRA_SAGAS_ENABLED) must be True or False, got {self.sagas_enabled!r}"
            )
        for name, variable in _SAGA_COUNTS:
            value = getattr(self, name)
            if not _is_int(value) or value < 1:
                raise ConfigurationError(f"{name} ({variable}) must be a positive integer, got {value!r}")
        for name, variable, zero in _SAGA_DURATIONS:
            value = getattr(self, name)
            if not _is_number(value) or not math.isfinite(value) or value < 0 or (value == 0 and not zero):
                kind = "a finite number of seconds, 0 or more" if zero else "a positive number of seconds"
                raise ConfigurationError(f"{name} ({variable}) must be {kind}, got {_show_duration(value)}")
        if self.sagas_relay_lease <= 0.01:
            raise ConfigurationError(
                _relay_lease_floor_message("sagas_relay_lease (SNODRA_SAGAS_RELAY_LEASE_MS)", self.sagas_relay_lease)
            )

    def _check_identity(self) -> None:
        url, issuer = self.jwks_url, self.issuer
        if url is not None:
            if not isinstance(url, str) or not url.strip():
                raise ConfigurationError("jwks_url (SNODRA_JWKS_URL) must be a URL or None")
            url = url.strip()
            parts = urlsplit(url)
            if _carries_userinfo(url) or parts.username is not None or parts.password is not None:
                # Before the scheme check: a URL with credentials is never written into an error, whatever its scheme.
                raise ConfigurationError(
                    "jwks_url (SNODRA_JWKS_URL) must carry no userinfo: the credentials of the issuer's endpoint are "
                    "not read from a URL"
                )
            if parts.scheme.lower() not in ("http", "https") or not parts.netloc:
                raise ConfigurationError("jwks_url (SNODRA_JWKS_URL) must be an http:// or https:// URL")
            object.__setattr__(self, "jwks_url", url)
            if not isinstance(issuer, str) or not issuer.strip():
                raise ConfigurationError(
                    "the issuer (issuer, SNODRA_ISSUER) is required with jwks_url (SNODRA_JWKS_URL): tokens of other "
                    f"issuers are refused, got {issuer!r}"
                )
        if issuer is not None:
            if not isinstance(issuer, str):
                raise ConfigurationError(f"issuer (SNODRA_ISSUER) must be a text or None, got {issuer!r}")
            object.__setattr__(self, "issuer", issuer.strip() or None)
        if not isinstance(self.roles_claim, str):
            raise ConfigurationError(
                f"roles_claim (SNODRA_SECURITY_ROLES_CLAIM) must be a claim path or scope, got {self.roles_claim!r}"
            )
        object.__setattr__(self, "roles_claim", self.roles_claim.strip() or "roles")

    def _check_credentials(self) -> None:
        credential = self.credentials
        kinds = "Token, TokenFile, ClientCredentials or a TokenSource (an object with async def token())"
        match credential:
            case None:
                pass
            case Token(value=value):
                if not isinstance(value, str) or not value.strip():
                    raise ConfigurationError("credentials Token (SNODRA_SERVER_TOKEN) is blank")
                object.__setattr__(self, "credentials", Token(value.strip()))
            case TokenFile(path=path):
                if not isinstance(path, str) or not path.strip():
                    raise ConfigurationError("credentials TokenFile (SNODRA_SERVER_TOKEN_FILE) names no file")
                object.__setattr__(self, "credentials", TokenFile(path.strip()))
            case ClientCredentials():
                object.__setattr__(self, "credentials", _checked_grant(credential))
            case _ if not is_token_source(credential):
                raise ConfigurationError(f"credentials must be {kinds}, got a {type(credential).__name__}")
        tls = self.tls
        if tls is not None:
            if not isinstance(tls, TLSConfig) or not all(_optional_text(v) for v in (tls.ca_file, tls.server_name)):
                raise ConfigurationError(
                    "tls (SNODRA_SERVER_TLS_ENABLED, SNODRA_SERVER_TLS_CA_FILE, SNODRA_SERVER_TLS_SERVER_NAME) must be "
                    f"a TLSConfig of texts or None, got a {type(tls).__name__}"
                )
            object.__setattr__(self, "tls", TLSConfig(_blank_none(tls.ca_file), _blank_none(tls.server_name)))
        pair = self.client_certificate
        if pair is not None:
            if not isinstance(pair, ClientCertificate):
                raise ConfigurationError(
                    f"client_certificate must be a ClientCertificate or None, got a {type(pair).__name__}"
                )
            for name, variable in (
                ("cert_file", "SNODRA_SERVER_TLS_CLIENT_CERT_FILE"),
                ("key_file", "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"),
            ):
                if _blank_none(getattr(pair, name)) is None:
                    raise ConfigurationError(f"client_certificate.{name} ({variable}) names no file")
            object.__setattr__(
                self, "client_certificate", ClientCertificate(pair.cert_file.strip(), pair.key_file.strip())
            )
            if credential is not None:
                raise ConfigurationError(
                    "credentials (SNODRA_SERVER_TOKEN, SNODRA_SERVER_TOKEN_FILE, SNODRA_SERVER_OAUTH2_*) and "
                    "client_certificate (SNODRA_SERVER_TLS_CLIENT_CERT_FILE, SNODRA_SERVER_TLS_CLIENT_KEY_FILE) "
                    "exclude each other: the hub reads the service from the certificate; configure one of them"
                )
            if self.tls is None:
                object.__setattr__(self, "tls", TLSConfig())

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None, **overrides: Any) -> Settings:
        """The settings the ``SNODRA_*`` variables of ``environ`` (the process environment by default) give, by the
        names, formats and defaults every Snodra library shares
        (https://snodra.damoreira.com/docs/library-authors/configuration/); ``overrides`` (fields) win over the
        environment.

        A blank variable is unset. A boolean is ``true``/``false``, ``on``/``off``, ``yes``/``no`` or ``1``/``0``, in
        any case. A duration is ``<NAME>_MS`` (whole milliseconds) or its unit form ``<NAME>`` (an integer and ``ms``,
        ``s``, ``m``, ``h`` or ``d``), never both, even when they agree. A map is ``key=value,key=value``. An old name
        (https://snodra.damoreira.com/docs/library-authors/configuration/#old-names) is refused, alone or beside its new
        name, naming its replacement; the Kafka and SQL ones too, so that a service on any add-on finds out. Every
        refusal is a :class:`ConfigurationError` naming the variable."""
        env: Mapping[str, str] = os.environ if environ is None else environ
        _env.refuse_old_names(env, OLD_VARIABLES)

        def get(name: str) -> str | None:
            return _env.value(env, name)

        values: dict[str, Any] = {}
        if (v := get("SNODRA_SERVICE_NAME")) is not None:
            values["service_name"] = v
        if (v := get("SNODRA_INSTANCE_ID")) is not None:
            values["instance_id"] = v
        if (v := get("SNODRA_SERVER_ADDRESS")) is not None:
            values["hub_address"] = tuple(e.strip() for e in v.split(",") if e.strip())
        for name, variable in _FLAGS:
            if (flag := _env.flag(env, variable)) is not None:
                values[name] = flag
        for name, variable, minimum, maximum in _COUNTS:
            if (n := _env.integer(env, variable, minimum=minimum, maximum=maximum)) is not None:
                values[name] = n
        for name, variable, zero in _DURATIONS:
            if (d := _env.read_duration(env, variable)) is not None:
                if d.seconds == 0 and not zero:
                    raise ConfigurationError(f"{d.variable} must be positive, got {d.text}")
                if name == "sagas_relay_lease" and d.seconds <= 0.01:
                    raise ConfigurationError(_relay_lease_floor_message(d.variable, d.seconds))
                values[name] = d.seconds
        lo = _env.duration(env, "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS")
        hi = _env.duration(env, "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS")
        if lo is not None or hi is not None:
            default_lo, default_hi = _DEFAULT_BACKOFF
            values["reconnect_backoff"] = (default_lo if lo is None else lo, default_hi if hi is None else hi)
        if (v := get("SNODRA_SERVER_TAGS")) is not None:
            values["tags"] = _env.mapping("SNODRA_SERVER_TAGS", v)
        if (timeout := _env.duration(env, "SNODRA_SERVER_REQUEST_TIMEOUT_MS")) is not None:
            values["request_timeout"] = timeout if timeout > 0 else None
        retry = _env_retry(env)
        if retry is not None:
            values["retry"] = retry
        if (v := get("SNODRA_SERVER_PRIORITIES")) is not None:
            values["priorities"] = _env_priorities("SNODRA_SERVER_PRIORITIES", v)
        if (v := get("SNODRA_JWKS_URL")) is not None:
            values["jwks_url"] = v
        if (v := get("SNODRA_ISSUER")) is not None:
            values["issuer"] = v
        if (v := get("SNODRA_SECURITY_ROLES_CLAIM")) is not None:
            values["roles_claim"] = v
        if (v := get("SNODRA_EVENTS_SOURCE")) is not None:
            values["events_source"] = v
        if (v := get("SNODRA_EVENTS_DEAD_LETTER_MODE")) is not None:
            mode = v.lower()
            if mode == "topic":
                raise ConfigurationError("SNODRA_EVENTS_DEAD_LETTER_MODE=topic was removed, use event-store")
            values["dead_letter_mode"] = mode
        if (v := get("SNODRA_EVENTS_SUBSCRIPTION_PREFIX")) is not None:
            values["subscription_prefix"] = v
        grant = _env_credentials(env, values)
        _env_tls(env, values)
        values |= overrides
        if "service_name" not in values:
            raise ConfigurationError("the service name (service_name, SNODRA_SERVICE_NAME) is required")
        if grant is not None and "credentials" not in overrides:
            uri, client_id, fields = grant
            values["credentials"] = ClientCredentials(uri, client_id or values["service_name"], **fields)
        return cls(**values)


def hub_targets(hubs: tuple[str, ...]) -> list[str]:
    """The gRPC targets of the hub addresses, in order, repeats dropped: ``host:port`` (``static://`` removed), or the
    one ``dns:///name:port``. Raises :class:`ConfigurationError` for anything else."""
    return [target.address for target in parse_targets(hubs)]


def _relay_lease_floor_message(label: str, value: float) -> str:
    return (
        f"{label} must be longer than the heartbeat floor ({duration_text_ms(10)}), "
        f"was {duration_text(value)}: the heartbeat renews it every max(lease / 3, {duration_text_ms(10)}), so a "
        "shorter lease would lapse before its first renewal"
    )


def _show_duration(value: object) -> str:
    """A duration value as a message writes it: the shared form for finite numbers, else its repr."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return repr(value)
    try:
        seconds = float(value)
    except OverflowError:
        return repr(value)
    if not math.isfinite(seconds):
        return repr(value)
    return duration_text(seconds)


def _show_backoff(backoff: object) -> str:
    if isinstance(backoff, tuple) and len(backoff) == 2:
        return f"({_show_duration(backoff[0])}, {_show_duration(backoff[1])})"
    return repr(backoff)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _check_backoff(backoff: object) -> None:
    if not isinstance(backoff, tuple) or len(backoff) != 2:
        raise ConfigurationError(
            "reconnect_backoff (SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS, SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS) must "
            f"be (min, max) in seconds, got {_show_backoff(backoff)}"
        )
    lo, hi = backoff
    if not _is_number(lo) or not math.isfinite(lo) or lo <= 0:
        raise ConfigurationError(
            "the reconnect backoff minimum (reconnect_backoff, SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS) must be "
            f"positive, got {_show_duration(lo)}"
        )
    if not _is_number(hi) or not math.isfinite(hi) or hi < lo:
        raise ConfigurationError(
            "the reconnect backoff maximum (reconnect_backoff, SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS) must be finite "
            f"and not below the minimum {_show_duration(lo)}, got {_show_duration(hi)}"
        )


def _optional_text(value: object) -> bool:
    return value is None or isinstance(value, str)


def _carries_userinfo(url: str) -> bool:
    """Whether the authority of url carries ``@``, read from the text so that every form is refused whatever
    :func:`~urllib.parse.urlsplit` makes of it: a scheme-less ``user:pw@host/x`` is read as the scheme ``user``, with
    the credentials in its path. Callers also check the parsed userinfo, for the forms no authority is read from
    (``//id:pw@host/x``)."""
    rest = url[url.find("://") + 3 :] if "://" in url else url
    ends = [i for i in (rest.find(c) for c in "/?#") if i != -1]
    return "@" in rest[: min(ends, default=len(rest))]


def _blank_none(value: str | None) -> str | None:
    return None if value is None or not value.strip() else value.strip()


def _checked_grant(grant: ClientCredentials) -> ClientCredentials:
    """grant with its texts trimmed; :class:`ConfigurationError` for one that cannot fetch a token."""
    for name in ("token_url", "client_id", "client_secret", "client_secret_file", "scope", "ca_file"):
        value = getattr(grant, name)
        if not _optional_text(value) or (name in ("token_url", "client_id") and value is None):
            raise ConfigurationError(f"ClientCredentials.{name} must be a text, got a {type(value).__name__}")
    url = grant.token_url.strip()
    parts = urlsplit(url)
    if _carries_userinfo(url) or parts.username is not None or parts.password is not None:
        # Before the scheme check: a URL with credentials is never written into an error, whatever its scheme.
        raise ConfigurationError(
            "ClientCredentials.token_url (SNODRA_SERVER_OAUTH2_TOKEN_URI) must carry no userinfo: the client is "
            "authenticated by client_id and its secret, not by a URL"
        )
    if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
        raise ConfigurationError(
            "ClientCredentials.token_url (SNODRA_SERVER_OAUTH2_TOKEN_URI) must be an http:// or https:// URL"
        )
    if parts.scheme.lower() == "http":
        log.warning(
            "The token endpoint of ClientCredentials (SNODRA_SERVER_OAUTH2_TOKEN_URI) is plain http://: the client "
            "secret and the access token travel unencrypted; use https://"
        )
    if not grant.client_id.strip():
        raise ConfigurationError("ClientCredentials.client_id (SNODRA_SERVER_OAUTH2_CLIENT_ID) must not be blank")
    secret, secret_file = _blank_none(grant.client_secret), _blank_none(grant.client_secret_file)
    if secret is None and secret_file is None:
        raise ConfigurationError(
            "ClientCredentials needs a client secret: client_secret (SNODRA_SERVER_OAUTH2_CLIENT_SECRET) or "
            "client_secret_file (SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE)"
        )
    return replace(
        grant,
        token_url=url,
        client_id=grant.client_id.strip(),
        client_secret=secret,
        client_secret_file=secret_file,
        scope=_blank_none(grant.scope),
        ca_file=_blank_none(grant.ca_file),
    )


def _env_credentials(
    env: Mapping[str, str], values: dict[str, Any]
) -> tuple[str, str | None, dict[str, str | None]] | None:
    """Sets the token of ``SNODRA_SERVER_TOKEN`` / ``_TOKEN_FILE`` in values; returns the grant of
    ``SNODRA_SERVER_OAUTH2_*`` (its URI, client id and other fields), built once the service is known."""
    token, token_file = _env.value(env, "SNODRA_SERVER_TOKEN"), _env.value(env, "SNODRA_SERVER_TOKEN_FILE")
    oauth = {name: _env.value(env, f"SNODRA_SERVER_OAUTH2_{name}") for name in _OAUTH2}
    uri = oauth.pop("TOKEN_URI")
    if uri is None:
        if any(v is not None for v in oauth.values()):
            raise ConfigurationError("the SNODRA_SERVER_OAUTH2_* variables need SNODRA_SERVER_OAUTH2_TOKEN_URI")
        if token_file is not None:
            values["credentials"] = TokenFile(token_file)
        elif token is not None:
            values["credentials"] = Token(token)
        return None
    if token is not None or token_file is not None:
        raise ConfigurationError(
            "SNODRA_SERVER_TOKEN / SNODRA_SERVER_TOKEN_FILE and SNODRA_SERVER_OAUTH2_TOKEN_URI exclude each other: "
            "configure one credential"
        )
    fields = {
        "client_secret": oauth["CLIENT_SECRET"],
        "client_secret_file": oauth["CLIENT_SECRET_FILE"],
        "scope": oauth["SCOPE"],
        "ca_file": oauth["CA_FILE"],
    }
    return uri, oauth["CLIENT_ID"], fields


def _env_tls(env: Mapping[str, str], values: dict[str, Any]) -> None:
    on = _env.flag(env, "SNODRA_SERVER_TLS_ENABLED")
    ca, name = _env.value(env, "SNODRA_SERVER_TLS_CA_FILE"), _env.value(env, "SNODRA_SERVER_TLS_SERVER_NAME")
    cert = _env.value(env, "SNODRA_SERVER_TLS_CLIENT_CERT_FILE")
    key = _env.value(env, "SNODRA_SERVER_TLS_CLIENT_KEY_FILE")
    if cert is not None or key is not None:
        if on is False:
            raise ConfigurationError(
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE and SNODRA_SERVER_TLS_CLIENT_KEY_FILE need TLS, but "
                "SNODRA_SERVER_TLS_ENABLED=false"
            )
        if cert is None or key is None:
            missing = "SNODRA_SERVER_TLS_CLIENT_CERT_FILE" if cert is None else "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"
            raise ConfigurationError(f"a client certificate needs both files: {missing} is not set")
        values["client_certificate"] = ClientCertificate(cert, key)
        values["tls"] = TLSConfig(ca, name)
    elif on:
        values["tls"] = TLSConfig(ca, name)
    elif ca is not None or name is not None:
        raise ConfigurationError(
            "SNODRA_SERVER_TLS_CA_FILE and SNODRA_SERVER_TLS_SERVER_NAME need SNODRA_SERVER_TLS_ENABLED=true"
        )


OLD_VARIABLES: Final = (
    _env.Rename("SNODRA_RECONNECT_BACKOFF_MIN_MS", "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS"),
    _env.Rename("SNODRA_RECONNECT_BACKOFF_MAX_MS", "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS"),
    _env.Rename("SNODRA_MAX_CONCURRENT_HANDLERS", "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS"),
    _env.Rename("SNODRA_SERVER_TLS", "SNODRA_SERVER_TLS_ENABLED"),
    _env.Rename("SNODRA_SERVER_TLS_CA", "SNODRA_SERVER_TLS_CA_FILE"),
    _env.Rename("SNODRA_SERVER_TLS_CLIENT_CERT", "SNODRA_SERVER_TLS_CLIENT_CERT_FILE"),
    _env.Rename("SNODRA_SERVER_TLS_CLIENT_KEY", "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"),
    _env.Rename("SNODRA_SERVER_OAUTH2_CA", "SNODRA_SERVER_OAUTH2_CA_FILE"),
    _env.Rename("SNODRA_CONSUMER_ENABLED", "SNODRA_EVENTS_CONSUMER_ENABLED"),
    _env.Rename("SNODRA_CONSUMER_MAX_ATTEMPTS", "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS"),
    _env.Rename("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT"),
    _env.Rename("SNODRA_KAFKA_BOOTSTRAP", "SNODRA_KAFKA_BOOTSTRAP_SERVERS"),
    _env.Rename("SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT"),
    _env.Rename("SNODRA_KAFKA_TOPIC", "SNODRA_EVENTS_SOURCE"),
    _env.Rename("SNODRA_KAFKA_DEAD_LETTER_MODE", "SNODRA_EVENTS_DEAD_LETTER_MODE"),
    _env.Rename("SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS", "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS"),
)
"""The old and removed names every Snodra library refuses at startup, each with its replacement
(https://snodra.damoreira.com/docs/library-authors/configuration/#old-names). None is read, not even as a fallback."""

_FLAGS: Final = (
    ("hub_enabled", "SNODRA_SERVER_ENABLED"),
    ("always_route_through_hub", "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB"),
    ("forward_jwt", "SNODRA_SECURITY_FORWARD_JWT"),
    ("outbox_enabled", "SNODRA_OUTBOX_ENABLED"),
    ("consumer_enabled", "SNODRA_EVENTS_CONSUMER_ENABLED"),
    ("sagas_enabled", "SNODRA_SAGAS_ENABLED"),
    ("store_init_schema", "SNODRA_STORE_INIT_SCHEMA"),
)
"""The boolean settings: field, variable."""

_COUNTS: Final = (
    ("max_concurrent_handlers", "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", 1, None),
    ("max_subscriptions", "SNODRA_SERVER_MAX_SUBSCRIPTIONS", 1, None),
    ("load_factor", "SNODRA_SERVER_LOAD_FACTOR", 0, None),
    ("outbox_batch_size", "SNODRA_OUTBOX_BATCH_SIZE", 1, None),
    ("outbox_max_attempts", "SNODRA_OUTBOX_MAX_ATTEMPTS", 1, None),
    ("consumer_max_attempts", "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", 1, None),
    ("sagas_max_attempts", "SNODRA_SAGAS_MAX_ATTEMPTS", 1, None),
    ("sagas_relay_max_attempts", "SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", 1, None),
)
"""The whole-number settings: field, variable, least value, greatest (None: the field's own check)."""

_DURATIONS: Final = (
    ("status_interval", "SNODRA_SERVER_STATUS_INTERVAL_MS", False),
    ("stream_credit_timeout", "SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", False),
    ("outbox_poll_interval", "SNODRA_OUTBOX_POLL_INTERVAL_MS", False),
    ("outbox_lease", "SNODRA_OUTBOX_LEASE_MS", False),
    ("dead_letter_retention", "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", False),
    ("sagas_relay_poll_interval", "SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", False),
    ("sagas_relay_lease", "SNODRA_SAGAS_RELAY_LEASE_MS", False),
    ("sagas_relay_initial_backoff", "SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", True),
    ("sagas_relay_max_backoff", "SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", True),
    ("sagas_relay_send_timeout", "SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", False),
    ("deadlines_poll_interval", "SNODRA_DEADLINES_POLL_INTERVAL_MS", False),
    ("deadlines_lease", "SNODRA_DEADLINES_LEASE_MS", False),
    ("external_calls_lease", "SNODRA_EXTERNAL_CALLS_LEASE_MS", False),
)
"""The durations ``from_env`` reads as they are: field, canonical variable, whether 0 is allowed."""

_SAGA_COUNTS: Final = (
    ("sagas_max_attempts", "SNODRA_SAGAS_MAX_ATTEMPTS"),
    ("sagas_relay_max_attempts", "SNODRA_SAGAS_RELAY_MAX_ATTEMPTS"),
)
"""The whole-number settings of the sagas: field, variable."""

_SAGA_DURATIONS: Final = tuple(row for row in _DURATIONS if row[0].startswith(("sagas_", "deadlines_", "external_")))
"""The durations of the sagas, the deadlines and the external calls: field, variable, whether 0 is allowed."""

_OAUTH2: Final = ("TOKEN_URI", "CLIENT_ID", "CLIENT_SECRET", "CLIENT_SECRET_FILE", "SCOPE", "CA_FILE")


def _is_number(value: object) -> bool:
    return isinstance(value, int | float) and not isinstance(value, bool)


def _env_retry(env: Mapping[str, str]) -> RetryPolicy | None:
    """The policy of ``SNODRA_SERVER_RETRY_*``, None unless ``SNODRA_SERVER_RETRY_ENABLED`` is true; every variable
    is checked even while retry is off."""
    on = _env.flag(env, "SNODRA_SERVER_RETRY_ENABLED") is True
    fields: dict[str, Any] = {}
    if (n := _env.integer(env, "SNODRA_SERVER_RETRY_MAX_ATTEMPTS")) is not None:
        fields["max_attempts"] = n
    if (d := _env.duration(env, "SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS")) is not None:
        fields["initial_backoff"] = d
    if (v := _env.value(env, "SNODRA_SERVER_RETRY_MULTIPLIER")) is not None:
        try:
            fields["multiplier"] = float(v)
        except ValueError:
            raise ConfigurationError(f"SNODRA_SERVER_RETRY_MULTIPLIER must be a number, got {v!r}") from None
    if (d := _env.duration(env, "SNODRA_SERVER_RETRY_MAX_BACKOFF_MS")) is not None:
        fields["max_backoff"] = d
    try:
        policy = RetryPolicy(**fields)
    except ValueError as e:
        names = {
            "max_attempts": "SNODRA_SERVER_RETRY_MAX_ATTEMPTS",
            "initial_backoff": "SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS",
            "multiplier": "SNODRA_SERVER_RETRY_MULTIPLIER",
            "max_backoff": "SNODRA_SERVER_RETRY_MAX_BACKOFF_MS",
        }
        variable = next((env for name, env in names.items() if f"RetryPolicy.{name} " in str(e)), "SNODRA_SERVER_RETRY")
        raise ConfigurationError(f"{variable}: {e}") from None
    return policy if on else None


def _env_priorities(name: str, value: str) -> dict[str, int]:
    priorities: dict[str, int] = {}
    for k, v in _env.mapping(name, value).items():
        if not re.fullmatch(r"[+-]?\d+", v) or int(v) not in _INT32:
            raise ConfigurationError(f"{name}: the priority of {k} must be a 32-bit integer, got {v!r}")
        priorities[k] = int(v)
    return priorities
