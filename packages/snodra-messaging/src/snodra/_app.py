"""The application: one service instance and its hub connections."""

from __future__ import annotations

import asyncio
import inspect
import itertools
import logging
import signal
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
from dataclasses import replace
from typing import Any, Literal, TypeVar, overload

from snodra import _credentials, _tls
from snodra._auth_status import AuthStatus
from snodra._catalogue import Contracts, contracts_of, declare
from snodra._codec import Codec, JsonCodec
from snodra._connection import HubConnection, Rejection
from snodra._control import ControlPlane
from snodra._deadletters import COLLECTION, AdminCalls, DeadLetters, ItemLocks
from snodra._deadline import DeadlineScheduler
from snodra._dispatch import Dispatcher
from snodra._durations import duration_text
from snodra._errors import ConfigurationError, NotRunHere, RegistrationClosed, SnodraError
from snodra._events import (
    DEFAULT_PROCESSOR,
    PUBLISH_NEEDS_EVENT_STORE,
    PUBLISH_NEEDS_STORE,
    EventRegistry,
    outbox_entry,
)
from snodra._eventstore import EventStore
from snodra._external import Idempotency, IdempotencyKey, IdempotentAdapter, check_key_function
from snodra._gather import Gathered, GatherStream, gather, scatter_gather_stream
from snodra._hubpb import hub_pb2
from snodra._identity import Guard, IdentityResolver
from snodra._ingress import ExternalEventIngress, IngressResult, check_source
from snodra._jwt import JwksVerifier
from snodra._local import LocalCalls
from snodra._local_dispatch import LocalEventDispatcher
from snodra._notice import NOTICE_DRAIN_TIMEOUT, Notice, NoticeLane, check_callback
from snodra._outbox import OutboxRelay, OutboxSettings
from snodra._pool import Pool
from snodra._processors import Processors
from snodra._registry import Kind, Registry, label_of
from snodra._retry import RetryPolicy
from snodra._saga import SagaModel, in_saga_handler
from snodra._saga_dispatch import SagaDispatchRelay
from snodra._saga_failure import NoticeDispatcher
from snodra._saga_failures import SagaFailures
from snodra._saga_runtime import SagaGaugeSampler, SagaRuntime
from snodra._send import Sender
from snodra._settings import Settings, hub_targets
from snodra._sources import ExternalSource, ExternalSourceProvider, ExternalSources, ExternalTranslator
from snodra._status import processor_gauges
from snodra._store import MessageStore, RetentionReporter, StoreLifecycle, StoreRetentions, now_ms
from snodra._store import Unsupported as StoreUnsupported
from snodra._stream_client import Stream, stream
from snodra._subscribe import Subscription, subscribe
from snodra._subscription_handler import Updates
from snodra._telemetry import Gauges, NoTelemetry, ProcessorGauges, Telemetry, _GuardedTelemetry
from snodra._timings import DEFAULT_TIMINGS, Timings

log = logging.getLogger(__name__)

H = TypeVar("H", bound=Callable[..., Awaitable[Any]])
IN = TypeVar("IN")
Q = TypeVar("Q")
R = TypeVar("R")
S = TypeVar("S", bound=Callable[..., AsyncIterator[Any]])
U = TypeVar("U")


class App:
    """One service instance: its handlers and its hub connections.

    Handlers and sagas are registered before ``start`` (``command_handler``, ``query_handler``,
    ``streaming_query_handler``, ``subscription_query_handler``, ``saga``); ``start`` opens a connection per hub;
    ``shutdown`` leaves the hubs in order (https://snodra.damoreira.com/docs/library-authors/protocol/, "Shutting
    down"). ``run`` does both around the process's life, and ``async with app:`` around a block. ``codec`` reads and
    writes the payloads (:class:`JsonCodec` by default).

    ``on_notice`` hears every :class:`Notice` a hub sends about a contract this instance uses (one with the
    snodra-catalog add-on, when such a contract is deprecated or breaks its type's compatibility policy). Each notice is
    also logged at WARN (once per kind and contract per hub stream) and counted (``Telemetry.notice_received``), with or
    without a callback. The callback is a plain function; it runs on a thread of the library, one notice at a time in
    arrival order, never on the event loop: one that blocks holds up only the notices behind it, and one that raises is
    logged and the next notice is delivered as usual. ``shutdown`` waits at most 1 s for the notices still queued, then
    drops them. A notice never stops the instance.

    Building it checks the credential files of the settings (a token file, a client secret file, the CA files, the
    client certificate pair): one that cannot be used is a :class:`ConfigurationError`.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        store: MessageStore | None = None,
        event_store: EventStore | None = None,
        codec: Codec | None = None,
        telemetry: Telemetry | None = None,
        on_notice: Callable[[Notice], None] | None = None,
        _timings: Timings | None = None,
        _clock: Callable[[], int] | None = None,
    ) -> None:
        if on_notice is not None:
            check_callback(on_notice)
        self._notices = NoticeLane(on_notice)
        self._settings = settings
        self._store = store
        _check_store_retentions(store, settings)
        self._event_store = event_store
        self._events = EventRegistry()
        self._saga_runtime: SagaRuntime | None = None
        self._saga_dispatch: SagaDispatchRelay | None = None
        self._deadlines: DeadlineScheduler | None = None
        self._saga_gauges: SagaGaugeSampler | None = None
        self._notice_dispatcher: NoticeDispatcher | None = None
        self._local_events: LocalEventDispatcher | None = None
        self._ingress: ExternalEventIngress | None = None
        self._source_registrations: dict[str, ExternalSource] = {}
        self._sources: ExternalSources | None = None
        self._sources_closed = False
        self._clock: Callable[[], int] = now_ms if _clock is None else _clock
        self._outbox_seq = itertools.count((self._clock() << 20) + 1)
        self._event_tasks: list[asyncio.Task[None]] = []
        self._telemetry: Telemetry = NoTelemetry() if telemetry is None else _GuardedTelemetry(telemetry)
        self._telemetry_given = telemetry is not None
        self._relay: OutboxRelay | None = None
        # The processors' gauges as last sampled on the event loop: the export thread reads this tuple, nothing else.
        self._processor_gauges: tuple[ProcessorGauges, ...] = ()
        # The status period and the saga, deadline and external-call clocks are the app's own settings: the shipped
        # timings with them applied (a test passes its own timings as given).
        self._timings = _settings_timings(settings) if _timings is None else _timings
        if settings.tls is not None:
            _tls.check_ca(settings.tls)
        self._credentials = _credentials.build(
            settings.credentials,
            service=settings.service_name,
            timings=self._timings,
            on_token_fetched=self._telemetry.token_fetched,
        )
        certificates = None
        if settings.client_certificate is not None:
            certificates = _tls.Certificates(settings.client_certificate, settings.service_name)
        self._certificates = certificates
        if self._credentials is not None and settings.tls is None and settings.hub_enabled:
            log.warning(
                "The hub %s of %s goes to %s without TLS: it travels unencrypted "
                "(configure tls, SNODRA_SERVER_TLS_ENABLED=true)",
                self._credentials.kind,
                settings.service_name,
                ", ".join(hub_targets(settings.hub_address)),
            )
        self._codec: Codec = JsonCodec() if codec is None else codec
        self._sagas = SagaModel(self._codec)
        self._registry = Registry()
        verifier = None
        if settings.jwks_url is not None and settings.issuer is not None:
            t = self._timings
            verifier = JwksVerifier(
                settings.jwks_url,
                settings.issuer,
                min_refresh=t.jwks_min_refresh,
                fetch_timeout=t.jwks_fetch_timeout,
                leeway=t.jwt_leeway,
            )
        self._identity = IdentityResolver(verifier, settings.roles_claim)
        self._dispatcher = Dispatcher(
            self._registry,
            self._codec,
            settings.max_concurrent_handlers,
            self._timings,
            identity=self._identity,
            stream_credit_timeout=settings.stream_credit_timeout,
            max_subscriptions=settings.max_subscriptions,
            telemetry=self._telemetry,
        )
        self._sender = Sender(self._codec, settings, self._timings, telemetry=self._telemetry)
        self._external = IdempotentAdapter(
            store=store,
            codec=self._codec,
            timings=self._timings,
            clock=self._clock,
            telemetry=self._telemetry,
        )
        self._dispatcher.external = self._external
        self._cert_seen: set[str] = set()
        self._processors: Processors | None = None
        self._control = ControlPlane(None)
        self._admin_calls = AdminCalls()
        admin_locks = ItemLocks()
        mode = settings.dead_letter_mode
        self._dead_letters = DeadLetters(
            mode,
            store if mode == COLLECTION else None,
            self._events,
            self._codec,
            None,
            self._clock,
            calls=self._admin_calls,
            locks=admin_locks,
        )
        self._saga_failures = SagaFailures(store, calls=self._admin_calls, locks=admin_locks)
        self._pool = Pool(
            settings,
            self._timings,
            self._dispatcher,
            on_answer=self._sender.on_answer,
            credentials=self._credentials,
            certificates=certificates,
            telemetry=self._telemetry,
            on_cert_presented=self._cert_presented,
            on_control=self._control.handle,
            processors=self._processor_statuses,
            on_notice=self._notices.received,
        )
        self._sender.pool = self._pool
        self._sender.local = LocalCalls(self._registry, self._dispatcher, self._codec, settings)
        self._sender.local.pool = self._pool
        self._commands = CommandBus(self)
        self._queries = QueryBus(self)
        self._event_bus = EventBus(self)
        self._processor_control = ProcessorControl(self)
        self._started = False
        self._shutting_down = False
        self._stop = asyncio.Event()  # a signal, or shutdown: run() stops waiting
        self._down = asyncio.Event()  # shutdown is over

    def _cert_presented(self, fp: str) -> None:
        seen = fp in self._cert_seen
        first = len(self._cert_seen) == 0
        if not seen:
            self._cert_seen.add(fp)
        if not seen and not first:
            self._telemetry.certificate_rotated()

    def _read_gauges(self) -> Gauges:
        """The gauges from memory: the outbox as the relay last counted it, the processors as last sampled, the sagas
        and the overdue deadlines as last counted. Called by the telemetry's export, possibly on another thread: it
        touches no store and takes no lock."""
        if self._shutting_down:
            return Gauges(handlers_in_flight=0, connected_hubs=0)
        relay = self._relay
        count = None if relay is None else relay.outbox_count
        oldest_age = 0.0
        if count is not None and count.oldest_ms is not None:
            oldest_age = max(0, self._clock() - count.oldest_ms) / 1000
        sampler = self._saga_gauges
        sagas = None if sampler is None else sampler.count
        deadlines = self._deadlines
        return Gauges(
            handlers_in_flight=self._dispatcher.handlers_in_flight,
            connected_hubs=len(self._pool._live()),
            outbox_counted=count is not None,
            outbox_pending=0 if count is None else count.pending,
            outbox_oldest_age=oldest_age,
            processors=self._processor_gauges,
            sagas_counted=sagas is not None,
            sagas_active={} if sagas is None else sagas.active,
            saga_dispatch_pending=0 if sagas is None else sagas.pending,
            deadlines_due={} if deadlines is None else deadlines.deadlines_due,
        )

    async def _sample_processor_gauges(self, processors: Processors) -> None:
        """Samples the processors' gauges from their status every ``gauge_sample`` seconds (at once first)."""
        while True:
            try:
                self._processor_gauges = tuple(processor_gauges(status) for status in processors.statuses())
            except Exception as error:
                log.warning("sampling the processor gauges failed, keeping the last values: %s", error)
            await asyncio.sleep(self._timings.gauge_sample)

    @property
    def instance_id(self) -> str:
        """The instance id this app registers (``Register.instance_id``)."""
        return self._settings.instance_id

    @property
    def rejection(self) -> Rejection | None:
        """The latest refusal of this instance's registration by any hub; never cleared."""
        return self._pool.rejection

    @property
    def auth_status(self) -> AuthStatus:
        """How this instance authenticates to the hubs and the health of that credential: the kind, an access token's
        expiry, the last token fetch error, the fetches and refreshes so far, and the client certificate with its
        rotations. Read-only and cheap: safe to call from a health endpoint, and it holds no token, secret or key. See
        :class:`AuthStatus`."""
        refreshes = self._pool.credentials_refreshes_sent
        certificates = self._certificates
        if certificates is not None:
            pair = certificates.current
            return AuthStatus(
                "certificate",
                credentials_refreshes_sent=refreshes,
                certificate_fingerprint=pair.fingerprint,
                certificate_not_after=pair.not_after,
                certificate_rotations=certificates.generation,
            )
        credential = self._credentials
        if credential is None:
            return AuthStatus("none", credentials_refreshes_sent=refreshes)
        return AuthStatus(
            credential.auth_kind,
            token_expires_at=credential.token_expires_at,
            last_token_error=credential.last_token_error,
            token_fetches=credential.token_fetches,
            credentials_refreshes_sent=refreshes,
        )

    def contracts(self) -> Contracts:
        """The message and event contracts this app declares to a hub, sorted by type, before or after :meth:`start`:
        one :class:`MessageContract` per handled command or query type and one :class:`EventContract` per consumed
        event type. A schema that cannot be generated or breaks the hub's limits, two handlers of one event type that
        disagree, or a saga stage that names an event type without its class raises :class:`InvalidContract`, as
        :meth:`start` would. A saga of an app with ``sagas_enabled=False`` never runs, so the events only it consumes
        are not declared. The saga failure notice ``snodra.SagaCommandFailed`` is dispatched inside the instance and
        has no event contract. See :class:`Contracts`."""
        # sagas_enabled off: start replaces the registered sagas with an empty model, so the contracts before it must
        # leave their events out too.
        sagas = self._sagas if self._settings.sagas_enabled else SagaModel(self._codec)
        return contracts_of(self._registry, self._events, sagas)

    @property
    def commands(self) -> CommandBus:
        """The command bus: :meth:`CommandBus.send`."""
        return self._commands

    @property
    def queries(self) -> QueryBus:
        """The query bus: :meth:`QueryBus.send`, :meth:`~QueryBus.scatter_gather`,
        :meth:`~QueryBus.scatter_gather_stream`, :meth:`~QueryBus.stream` and :meth:`~QueryBus.subscribe`."""
        return self._queries

    @property
    def events(self) -> EventBus:
        """The event bus: :meth:`EventBus.publish`."""
        return self._event_bus

    @property
    def processor_control(self) -> ProcessorControl:
        """Pauses and resumes the event processors: :meth:`ProcessorControl.pause` and
        :meth:`ProcessorControl.resume`."""
        return self._processor_control

    @property
    def dead_letters(self) -> DeadLetters:
        """The dead letters of the processors this instance runs (mode ``collection``): list, get, count, retry, retry
        all and discard, for the service's own admin endpoints. The hub's control actions run the same code. See
        :class:`DeadLetters`."""
        return self._dead_letters

    @property
    def saga_failures(self) -> SagaFailures:
        """The parked saga events (``saga_failures``): list, retry, retry all and discard. See :class:`SagaFailures`."""
        return self._saga_failures

    def _running_processors(self, processor: str, what: str) -> Processors:
        self._admin_calls.check(what)
        processors = self._processors
        if processors is None or not processors.runs(processor):
            raise NotRunHere(f"processor {processor} does not run on this instance: use an instance that runs it")
        return processors

    @overload
    def command_handler(self, fn: H, /) -> H: ...
    @overload
    def command_handler(self, fn: None = None, /, *, guard: Guard | None = None) -> Callable[[H], H]: ...
    def command_handler(self, fn: H | None = None, /, *, guard: Guard | None = None) -> H | Callable[[H], H]:
        """Registers a command handler, bare (``@app.command_handler``) or called (``@app.command_handler()``): an
        ``async def`` whose first parameter is annotated with a ``@message_type`` class, the type it handles; what it
        returns is the reply (``None`` answers ``{}``). Raises ``TypeError`` for what cannot be served and
        :class:`RegistrationClosed` after ``start``, naming the handler. Returns the function unchanged.

        ``guard`` (:func:`authenticated`, :func:`role`, :func:`caller_matches`, :func:`message_matches`) says who may
        call it: a request without a verified caller is answered ``UNAUTHENTICATED`` before its payload is decoded, a
        caller the rule refuses ``PERMISSION_DENIED`` once it decoded (a :func:`message_matches` rule reads that decoded
        message too). A guard needs ``Settings.jwks_url``: without it, a guarded handler is a
        :class:`ConfigurationError` naming it."""
        return self._handler("command", fn, guard)

    @overload
    def idempotent_command_handler(
        self,
        fn: H,
        /,
        *,
        guard: Guard | None = None,
        external_idempotent: bool = False,
        key: IdempotencyKey | None = None,
    ) -> H: ...
    @overload
    def idempotent_command_handler(
        self,
        fn: None = None,
        /,
        *,
        guard: Guard | None = None,
        external_idempotent: bool = False,
        key: IdempotencyKey | None = None,
    ) -> Callable[[H], H]: ...
    def idempotent_command_handler(
        self,
        fn: H | None = None,
        /,
        *,
        guard: Guard | None = None,
        external_idempotent: bool = False,
        key: IdempotencyKey | None = None,
    ) -> H | Callable[[H], H]:
        """Registers an idempotent command handler, bare (``@app.idempotent_command_handler``) or called
        (``@app.idempotent_command_handler(external_idempotent=True)``).

        Each call is recorded in the message store's ``external_calls`` under its idempotency key before the body
        runs: the first call wins, a repeat after success returns the first reply without running the body, a repeat
        after a permanent failure replays the stored error, and one after an unknown outcome reports it again. The key
        is the request's ``idempotency-key`` header, or ``key(command, info)``: a plain function of the decoded
        command and its :class:`MessageInfo` (an adapter that polls puts the attempt in it). A key that is missing,
        blank, not text or cannot be derived fails the call with a :class:`HandlerError` naming the handler, before
        the record and the body. Keys are not set apart per handler: two handlers that derive one key share one record,
        so give each handler keys of its own. ``external_idempotent`` says the partner de-duplicates by the key: a
        lapsed ``IN_PROGRESS`` record is taken over and the body runs again; without it, the call is given up as
        unknown and the body never runs automatically. The record's writes are their own, so a rolled-back handler
        never forgets a call that happened.

        Raise :class:`snodra.Retryable` for a failure a later attempt may cure (the relay owns the backoff) and
        :class:`snodra.UnknownOutcome` when the external call may or may not have happened. Any other exception is
        stored as a permanent failure and replayed; a panic is settled as an unknown outcome. A body cancelled with
        its caller leaves the record ``IN_PROGRESS`` until its lease lapses. The handler needs the message store and
        its external-calls port: :meth:`start` probes it after the schema is prepared. ``guard`` is that of
        :meth:`command_handler`. Raises ``TypeError`` for what cannot be served (a ``key`` that is not a plain
        function included) and :class:`RegistrationClosed` after ``start``. Returns the function unchanged."""
        if not isinstance(external_idempotent, bool):
            raise TypeError(f"external_idempotent must be True or False, got {external_idempotent!r}")
        if guard is not None and not isinstance(guard, Guard):
            raise TypeError(f"guard must be made by authenticated(), role() or caller_matches(), got {guard!r}")
        check_key_function(key)

        def register(f: H) -> H:
            self._check_guard(f, guard)
            self._registry.add(
                "command",
                f,
                guard,
                idempotent=True,
                partner_idempotent=external_idempotent,
                key=key,
            )
            return f

        return register if fn is None else register(fn)

    @overload
    def query_handler(self, fn: H, /) -> H: ...
    @overload
    def query_handler(
        self, fn: None = None, /, *, shared: bool = False, guard: Guard | None = None
    ) -> Callable[[H], H]: ...
    def query_handler(
        self, fn: H | None = None, /, *, shared: bool = False, guard: Guard | None = None
    ) -> H | Callable[[H], H]:
        """Registers a point query handler, as :meth:`command_handler` registers a command handler.

        ``shared=True`` registers its type as a shared query type (``Register.shared_query_types``): many services may
        own it, a point query goes to one live instance of any owner, a gather asks all of them. Every owner must
        register it shared (the hub refuses a type registered exclusive by one owner and shared by another). A point
        query of a shared type this instance handles still goes through the hub, never in-process, so that the hub
        spreads it over every owner."""
        if not isinstance(shared, bool):
            raise TypeError(f"shared must be True or False, got {shared!r}")
        return self._handler("query", fn, guard, shared=shared)

    def _handler(self, kind: Kind, fn: H | None, guard: Guard | None, *, shared: bool = False) -> H | Callable[[H], H]:
        if guard is not None and not isinstance(guard, Guard):
            raise TypeError(f"guard must be made by authenticated(), role() or caller_matches(), got {guard!r}")

        def register(f: H) -> H:
            self._check_guard(f, guard)
            self._registry.add(kind, f, guard, shared=shared)
            return f

        return register if fn is None else register(fn)

    @overload
    def streaming_query_handler(self, fn: S, /) -> S: ...
    @overload
    def streaming_query_handler(
        self, fn: None = None, /, *, shared: bool = False, guard: Guard | None = None
    ) -> Callable[[S], S]: ...
    def streaming_query_handler(
        self, fn: S | None = None, /, *, shared: bool = False, guard: Guard | None = None
    ) -> S | Callable[[S], S]:
        """Registers a streaming query handler, bare (``@app.streaming_query_handler``) or called
        (``@app.streaming_query_handler()``): an ``async def`` generator whose first parameter is annotated with a
        ``@message_type`` class, the query type it serves, and whose items are the stream's parts. A query of its type
        is answered in mode ``STREAMING`` only (``App.queries.stream``); a unary query of it is ``INVALID_REQUEST``.

        ``shared=True`` registers its type as a shared query type (``Register.shared_query_types``), as
        :meth:`query_handler` does: many services may own it, and a stream goes to one live instance that owns it.
        Every owner must register it shared (the hub refuses a type registered exclusive by one owner and shared by
        another). A point query of a shared streaming type this instance handles still goes through the hub, never
        in-process, and the hub's streaming-handler mode cell refuses it ``INVALID_REQUEST``. ``guard`` is that of
        :meth:`command_handler`. Returns the function unchanged."""
        if not isinstance(shared, bool):
            raise TypeError(f"shared must be True or False, got {shared!r}")
        if guard is not None and not isinstance(guard, Guard):
            raise TypeError(f"guard must be made by authenticated(), role() or caller_matches(), got {guard!r}")

        def register(f: S) -> S:
            self._check_guard(f, guard)
            self._registry.add("query", f, guard, shared=shared, stream=True)
            return f

        return register if fn is None else register(fn)

    def _check_guard(self, fn: object, guard: Guard | None) -> None:
        if guard is not None and not self._identity.verifies:
            raise ConfigurationError(
                f"handler {label_of(fn)} requires an authenticated caller (guard={guard!r}) but no JWKS is "
                "configured to verify forwarded tokens: set jwks_url (SNODRA_JWKS_URL) and issuer (SNODRA_ISSUER); "
                "without them every caller is anonymous"
            )

    def subscription_query_handler(
        self, *, update: type[U], shared: bool = False, guard: Guard | None = None
    ) -> Callable[[Callable[[Q], Awaitable[Any]]], Updates[Q, U]]:
        """Registers a subscription query handler and returns the :class:`Updates` that pushes its updates.

        The decorated ``async def`` takes the query (a ``@message_type`` class) and returns the subscription's *initial
        result*; the type is served in mode ``SUBSCRIPTION`` only (``App.queries.subscribe``), and a unary query of it
        is ``INVALID_REQUEST`` unless its id is the hub's initial request ``<id>#0``. ``update`` is the class of the
        updates the returned :class:`Updates` emits (``emit(match, update)``, ``complete(match)``, ``fail(match,
        error)``, all on the app's event loop). ``shared=True`` registers it as a shared subscription type
        (``Register.shared_query_types`` as well as ``Register.subscription_query_types``); ``guard`` is that of
        :meth:`command_handler`."""
        if not isinstance(update, type):
            raise TypeError(f"update must be the class of the updates, got {update!r}")
        if not isinstance(shared, bool):
            raise TypeError(f"shared must be True or False, got {shared!r}")
        if guard is not None and not isinstance(guard, Guard):
            raise TypeError(f"guard must be made by authenticated(), role() or caller_matches(), got {guard!r}")

        def register(fn: Callable[[Q], Awaitable[Any]]) -> Updates[Q, U]:
            self._check_guard(fn, guard)
            handler = self._registry.add("query", fn, guard, shared=shared, subscription=True, update=update)
            return Updates(self._dispatcher.subscriptions, self._codec, handler.type, handler.message, update)

        return register

    def saga(self, name: str | None = None) -> Callable[[type], type]:
        """Registers a saga class (``@app.saga("payment")``); raises :class:`~snodra.SagaError` for a bad definition.

        The class needs a no-argument constructor, at least one ``@saga_start`` handler, and its fields must round-trip
        through the codec as JSON. Handlers are ``async def`` methods taking the event and optionally a
        :class:`~snodra.SagaContext`; they record what they send instead of sending it.
        """
        if isinstance(name, type):
            cls = name
            self._sagas.add(cls, None)
            return cls

        def register(cls: type) -> type:
            self._sagas.add(cls, name)
            return cls

        return register

    @overload
    def event_handler(self, fn: H, /) -> H: ...
    @overload
    def event_handler(
        self, fn: None = None, /, *, processing_group: str | None = None, replay: bool = True
    ) -> Callable[[H], H]: ...
    def event_handler(
        self, fn: H | None = None, /, *, processing_group: str | None = None, replay: bool = True
    ) -> H | Callable[[H], H]:
        """Registers an event handler, bare (``@app.event_handler``) or called (``@app.event_handler()``): an
        ``async def`` whose first parameter is annotated with a ``@message_type`` class, the event type it handles.

        The handler runs in the ``default`` processor unless ``processing_group`` names another: its own subscription
        ``<service>.<processor>``, its own stage-1 markers ``processor:<processor>:<eventId>`` and its own read of the
        events, so one event type handled in two processors reaches both and a failure in one does not affect the other.
        A name matches ``[a-z0-9][a-z0-9-]{0,47}`` (at most 48 characters) and is not ``default``: that is where
        handlers without one run, and naming it explicitly is refused. ``replay=False`` marks a handler that a replay
        after a reset does not run again.

        A handler of a delivered event runs in the processor's transaction with the event's stage-1 marker: its writes
        (and the events it publishes) commit with the marker, and an event whose marker is recorded already (a
        duplicate) runs no handler. An event of a type no handler of the processor handles is acknowledged and runs
        nothing. The handler reads :func:`current_message` (the event's id, type, correlation id and headers) and
        :func:`current_caller` is ``None``: an event carries a ``userId``, never a token.

        An event handler needs the message store (``store=``) and the event store (``event_store=``): :meth:`start`
        fails without them, naming the missing add-on. Commands, queries and subscription queries need neither.
        Raises ``TypeError`` for a function that cannot be an event handler and :class:`RegistrationClosed` after
        ``start``. Returns the function unchanged.
        """

        def register(f: H) -> H:
            self._events.add(f, processor=processing_group, replay=replay)
            return f

        return register if fn is None else register(fn)

    @overload
    def reset_handler(self, fn: H, /) -> H: ...
    @overload
    def reset_handler(self, processor: str = "default", /) -> Callable[[H], H]: ...
    def reset_handler(self, arg: H | str | None = None, /) -> H | Callable[[H], H]:
        """Registers a reset handler of the ``default`` processor (bare, ``@app.reset_handler``, or
        ``@app.reset_handler()``) or of a named one (``@app.reset_handler("mail")``): an ``async def`` taking a
        :class:`ResetContext` or no parameter.

        A reset handler runs when a reset of its processor replays anything, before the reset deletes a stage-1 marker
        or moves a position: it clears the projection the processor derives from the events, so the replay can rebuild
        it. A handler that raises fails the reset (``RESET_HANDLER_FAILED``) and nothing moves. Raises ``TypeError`` for
        a function that cannot be a reset handler, ``ValueError`` for a processor name outside
        ``[a-z0-9][a-z0-9-]{0,47}`` and :class:`RegistrationClosed` after ``start``. Returns the function unchanged.
        """
        if arg is None:
            return lambda fn: self._add_reset(fn, "default")
        if isinstance(arg, str):
            return lambda fn: self._add_reset(fn, arg)
        if callable(arg):
            return self._add_reset(arg, "default")
        raise TypeError(f"a reset handler is a function or a processor name, got {arg!r}")

    @overload
    def idempotent_event_handler(self, fn: H, /) -> H: ...
    @overload
    def idempotent_event_handler(
        self,
        fn: None = None,
        /,
        *,
        key: IdempotencyKey | None = None,
        external_idempotent: bool = False,
        processing_group: str | None = None,
        replay: bool = True,
    ) -> Callable[[H], H]: ...
    def idempotent_event_handler(
        self,
        fn: H | None = None,
        /,
        *,
        key: IdempotencyKey | None = None,
        external_idempotent: bool = False,
        processing_group: str | None = None,
        replay: bool = True,
    ) -> H | Callable[[H], H]:
        """Registers an idempotent event handler, bare (``@app.idempotent_event_handler``) or called
        (``@app.idempotent_event_handler(key=lambda event, info: f"stamp:{event.job_id}")``): an event handler (see
        :meth:`event_handler` for ``processing_group`` and ``replay``) that is an adapter to an external system, so its
        body runs once per key whatever the deliveries.

        The call is recorded in the message store's ``external_calls`` as for :meth:`idempotent_command_handler`, and
        a repeat of the key does not run the body: after a success it does nothing, after a permanent failure it raises
        the stored error, after an unknown outcome :class:`snodra.UnknownOutcome`. ``key(event, info)`` derives the key
        from the decoded event and its :class:`MessageInfo`; without it the key is the event's ``idempotency-key``
        header, which events rarely carry. A missing or blank key fails the attempt with a :class:`HandlerError`
        naming the handler, before the record and the body. Keys are not set apart per handler: give each handler keys
        of its own.

        The body runs inside the processor's transaction (with the event's stage-1 marker); the record's writes are
        their own, so a rolled-back attempt never forgets a call that happened, and each of them takes a second store
        connection while the transaction holds the first. A body cancelled with its caller (a webhook client that
        went away from :meth:`accept_external`, a shutdown past its budget, a reset past the handler drain) leaves the
        record ``IN_PROGRESS`` until its lease lapses. A second event whose key is still in flight, or one that comes
        again within the lease after a body was cancelled or the instance stopped, fails as "in progress", as does a
        stored failure or unknown outcome; what happens next depends on where the event came from: a processor retries
        it and then parks it as a dead letter, :meth:`accept_external` raises it to its caller, and a partner's source
        (:meth:`external_source`) retries it its attempts and then logs it, skips it and commits its offset. A known
        limit of the last: a partner's record read again while an earlier, cancelled body's record is still
        ``IN_PROGRESS`` within its lease is skipped for good, and whether its external call happened stays unknown.

        Raises ``TypeError`` for a function that cannot be an event handler or a ``key`` that is not a plain function,
        ``ValueError`` for a processor name outside ``[a-z0-9][a-z0-9-]{0,47}`` and :class:`RegistrationClosed` after
        ``start``. Returns the function unchanged.
        """
        if not isinstance(external_idempotent, bool):
            raise TypeError(f"external_idempotent must be True or False, got {external_idempotent!r}")
        check_key_function(key)
        idempotency = Idempotency(key=key, external_idempotent=external_idempotent)

        def register(f: H) -> H:
            self._events.add(
                f, processor=processing_group, replay=replay, idempotency=idempotency, adapter=self._external
            )
            return f

        return register if fn is None else register(fn)

    def _add_reset(self, fn: H, processor: str) -> H:
        self._events.add_reset(fn, processor=processor)
        return fn

    async def accept_external(
        self,
        source: str,
        dedupe_key: str,
        event: object,
        *,
        headers: Mapping[str, str] | None = None,
    ) -> IngressResult:
        """Applies ``event``, which came from outside (a partner's webhook), once for ``source`` and ``dedupe_key``:
        this service's event handlers of every processor, then its sagas, **before it returns**. It never goes to the
        event store.

        ``source`` names the partner and ``dedupe_key`` is the partner's own delivery or event id, stable across its
        retries; the dedupe id ``<source>:<dedupe_key>`` is the id the handlers see (:func:`snodra.current_message`,
        and the ``id`` header), with the ``source``, ``type`` and ``snodra-schema-version`` headers, and the
        ``correlationId`` header of ``headers`` or else the dedupe id as the correlation id. ``headers`` are extra
        headers for the handlers (a saga's ``header=`` association reads them).

        An event from outside has **no caller and no user**: ``current_caller()`` is ``None``, the events a handler
        publishes carry an empty ``userId``, and the commands it sends forward no token. The ``authorization`` and
        ``userId`` headers of ``headers`` (in any letter case) are dropped, so a partner's request headers cannot give
        the event an identity.

        The dedupe id keys the markers of the handlers and the sagas, so a delivery the partner sends again is applied
        once. After a dispatch that succeeded, the marker ``ingress:<dedupe id>`` is recorded in the processed events;
        a later call finds it and answers :attr:`IngressResult.DUPLICATE` without dispatching. Two simultaneous
        deliveries of one dedupe id, in one instance or in two, may both dispatch: the markers apply the event once and
        only one caller is told :attr:`IngressResult.ACCEPTED`. The other gets the message store's answer for the
        marker both write at once: :attr:`IngressResult.DUPLICATE` with a SQL store (the second write waits for the
        first and finds it), a :class:`snodra.Conflict` with the in-memory and MongoDB stores. Answer 5xx on that
        error: the partner retries, and the retry is a duplicate.

        An event nobody here handles is :attr:`~IngressResult.ACCEPTED` with a warning and no marker: the partner must
        not retry what this service never uses. An event of another version of its type than the handlers and the
        sagas consume is skipped and :attr:`~IngressResult.ACCEPTED` (logged at most once a minute per source, type and
        version). A handler failure is raised after the other processors and the sagas ran, and leaves no
        ``ingress:`` marker: answer 5xx, the partner retries and the retry is applied where it was not yet.

        Call it outside a transaction of the message store, on a started app with a message store (``store=``).
        Raises ``ValueError`` for a blank ``source`` or ``dedupe_key`` and for the reserved sources ``processor``,
        ``saga``, ``ingress`` and ``failed``, ``TypeError`` for an event that is not a ``@message_type`` instance,
        ``RuntimeError`` before :meth:`start` and :class:`ConfigurationError` without a message store.
        """
        if not self._started:
            raise RuntimeError("accept_external needs a started app: call it after App.start")
        if self._ingress is None:
            raise ConfigurationError(
                "accepting an event from outside needs a message store: pass store= to App "
                "(snodra.MemoryStore runs the in-memory one, not durable: tests and local runs)"
            )
        return await self._ingress.accept(source, dedupe_key, event, headers)

    def external_source(
        self, name: str, provider: ExternalSourceProvider
    ) -> Callable[[ExternalTranslator], ExternalTranslator]:
        """Registers a partner's source: ``provider`` reads it (the Kafka add-on's ``KafkaExternalSource`` for a
        partner's Kafka topic) and the decorated function translates each of its records into one of this service's
        events, or ``None`` to ignore the record. The translator is a plain, cheap function (it runs on the event
        loop); an ``async`` one is a ``TypeError``::

            @app.external_source("printer", KafkaExternalSource("printer", "orders-service", config))
            def printer(record: snodra.ExternalRecord) -> snodra.TranslatedEvent | None: ...

        From :meth:`start` to :meth:`shutdown`, one reader per source reads the provider's subscription (a consumer
        group of its own on Kafka), whatever ``consumer_enabled`` says and whatever the service's own event store is.
        Each record's event is applied **locally**, as :meth:`accept_external` applies one: the event handlers of every
        processor that has one for its type, then the sagas, never the event store; with no caller and no user (the
        record's ``authorization`` and ``userId`` headers, in any letter case, are dropped).

        The dedupe id is ``<name>:<dedupe_key>`` when the translator gives a key (the partner's own event id), else
        ``<name>:<segment>:<position>`` (``<name>:<partition>:<offset>`` on Kafka); it keys the handlers' and the sagas'
        markers, so a record read twice, or two records with one key, are applied once. The handlers read it as the
        message's id and in the ``id`` header, with the ``type``, ``source`` (``name``) and ``snodra-schema-version``
        (the version of the class the record became) headers over the record's own, and the record's
        ``correlationId`` header, or else the dedupe id, as the correlation id.

        A record is acknowledged once it was applied, ignored (``None``) or given up, never before; a failed
        acknowledgement is logged and the reading goes on (a later one covers it, and a record that comes again is a
        no-op by its markers). The translator gets a fresh record on every attempt. An exception from
        the translator or a handler retries the record every ``event_handler_backoff`` seconds, up to
        ``consumer_max_attempts`` invocations in all (``SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS``); then it is logged at
        error (never its payload) and skipped. A :class:`DecodeError` skips it at once. Nothing is ever dead-lettered
        and the source never stops for a record. A failed subscription is closed and joined again after a backoff (1 s
        doubling to 30 s). A reader ended by a ``BaseException`` that is not an ``Exception`` stays stopped and is
        listed in :attr:`stopped_sources`.

        Needs a message store (``store=``): :meth:`start` raises :class:`ConfigurationError` without one. Raises
        ``ValueError`` for a blank name, the reserved names ``processor``, ``saga``, ``ingress`` and ``failed``, a
        name registered already, and a provider whose own string ``name`` attribute (a ``KafkaExternalSource``'s)
        is another one; ``TypeError`` for a provider or translator that is not one (an ``async`` translator
        included), and :class:`RegistrationClosed` after :meth:`start`. Returns the translator unchanged.
        """
        if self._sources_closed:
            raise RegistrationClosed(f"external source {name!r}: sources are registered before the app starts")
        check_source(name)
        if name in self._source_registrations:
            raise ValueError(f"external source {name!r} is registered twice: source names must be unique")
        if not isinstance(provider, ExternalSourceProvider):
            raise TypeError(
                f"external source {name!r}: the provider must have source, subscription and an async subscribe(), "
                f"got {type(provider).__qualname__}"
            )
        named = getattr(provider, "name", None)
        if isinstance(named, str) and named != name:
            raise ValueError(
                f"external source {name!r}: its provider is the source {named!r}; register it under the name it was "
                "made with"
            )

        def register(translate: ExternalTranslator) -> ExternalTranslator:
            if not callable(translate):
                raise TypeError(
                    f"external source {name!r}: the translator must be a function of an ExternalRecord, "
                    f"got {type(translate).__qualname__}"
                )
            call = translate if inspect.isroutine(translate) else type(translate).__call__
            if inspect.iscoroutinefunction(call) or inspect.iscoroutinefunction(translate):
                raise TypeError(
                    f"external source {name!r}: the translator must be a plain function, not an async one: "
                    f"{translate!r}"
                )
            if self._sources_closed:
                raise RegistrationClosed(f"external source {name!r}: sources are registered before the app starts")
            if name in self._source_registrations:
                raise ValueError(f"external source {name!r} is registered twice: source names must be unique")
            self._source_registrations[name] = ExternalSource(name, provider, translate)
            return translate

        return register

    @property
    def stopped_sources(self) -> frozenset[str]:
        """The external sources whose reader a ``BaseException`` that is not an ``Exception`` ended (logged at error):
        nothing reads them until the service starts again. Empty while every source reads."""
        return frozenset() if self._sources is None else self._sources.stopped

    def hub_ids(self) -> list[str]:
        """``RegisterAck.hub_id`` of every hub this instance holds a live stream to (its address when empty), one per
        hub id, sorted."""
        return self._pool.hub_ids()

    @property
    def subscriptions_served(self) -> int:
        """How many subscription targets this instance serves now (every open subscription, pending admissions
        included)."""
        return self._dispatcher.subscriptions_served

    @property
    def handlers_in_flight(self) -> int:
        """The handlers of hub requests running now, over every hub: a request waiting for its local permit
        included."""
        return self._dispatcher.handlers_in_flight

    async def handlers_idle(self, timeout: float | None = None) -> None:  # noqa: ASYNC109 (the API takes a timeout)
        """Returns once no handler of a hub request is running; ``TimeoutError`` after ``timeout`` (None: no
        bound)."""
        async with asyncio.timeout(timeout):
            while self._dispatcher.handlers_in_flight:  # noqa: ASYNC110 (no event tells when the last one ended)
                await asyncio.sleep(0.02)

    async def start(self) -> None:
        """Opens a connection per hub and returns at once; the connections register and reconnect on their own."""
        if self._shutting_down:
            raise RuntimeError("the app was shut down")
        if self._started:
            raise RuntimeError("the app is already started")
        self._registry.close()
        self._events.close()
        if not self._settings.sagas_enabled:
            # Sagas turned off (SNODRA_SAGAS_ENABLED=false): a registered saga is not run and needs no store.
            if self._sagas.definitions():
                log.info("Sagas are turned off (sagas_enabled, SNODRA_SAGAS_ENABLED): the registered sagas do not run")
            self._sagas = SagaModel(self._codec)
        self._sagas.close()
        self._sources_closed = True
        self._check_event_startup()
        self._check_source_startup()
        await self._check_store_ports()
        contracts, event_contracts = declare(self._registry, self._events, self._sagas)
        await self._prepare_store()
        await self._open_event_store()
        await self._check_external_startup()
        self._saga_runtime = self._build_saga_runtime()
        self._build_local_dispatch()
        self._processors = self._build_processors()
        self._control.attach(self._processors)
        self._saga_failures.attach(self._saga_runtime)
        if self._processors is not None:
            await self._processors.start()
        self._admin_calls.open()
        self._start_sources()
        self._dispatcher.subscriptions.bind(asyncio.get_running_loop())
        registry = self._registry
        self._pool.declare(
            registry.types("command"),
            registry.types("query"),
            registry.shared_types(),
            registry.subscription_types(),
            contracts,
            event_contracts,
        )
        self._started = True
        if not self._shutting_down:
            self._telemetry.observe_gauges(self._read_gauges)
        self._pool.start()
        self._start_events()
        self._start_store_background()

    async def _prepare_store(self) -> None:
        """Hands the message store its clock, then prepares or checks its schema when it implements the lifecycle."""
        if self._store is None:
            return
        use_clock = getattr(self._store, "use_clock", None)
        if callable(use_clock):
            use_clock(self._clock)
        if not isinstance(self._store, StoreLifecycle):
            return
        prepare = self._settings.store_init_schema
        what = "prepare" if prepare else "check"
        try:
            if prepare:
                await self._store.init_schema()
            else:
                await self._store.check_schema()
        except Exception as error:
            raise SnodraError(f"the message store {self._store.name} could not {what} its schema: {error}") from error

    async def _open_event_store(self) -> None:
        """Opens the event store when it has an asynchronous ``open`` (the RabbitMQ Streams store asks its management
        API's overview once there); a failure fails the startup."""
        if self._event_store is None:
            return
        opener = getattr(self._event_store, "open", None)
        if opener is None or not callable(opener):
            return
        result = opener()
        if inspect.isawaitable(result):
            await result

    async def _check_external_startup(self) -> None:
        """Refuses an idempotent handler without a usable external-call port, after the schema is ready."""
        commands = self._registry.idempotent_handlers()
        events = self._events.idempotent_handlers()
        if commands:
            what, type_ = "command", commands[0].type
        elif events:
            what, type_ = "event", events[0].type
        else:
            return
        named = f"the idempotent {what} handler for {type_}"
        if self._store is None:
            raise ConfigurationError(
                f"{named} needs a message store: pass store= to App "
                "(snodra.MemoryStore runs the in-memory one, not durable: tests and local runs)"
            )
        try:
            port = self._store.external
        except StoreUnsupported as error:
            raise ConfigurationError(
                f"{named} needs the message store's external calls port; "
                f"the message store {self._store.name} does not provide it ({error})"
            ) from error
        except Exception as error:
            raise ConfigurationError(
                f"{named} needs the message store's external calls port; "
                f"the message store {self._store.name} could not provide it ({error})"
            ) from error
        if port is None:
            raise ConfigurationError(
                f"{named} needs the message store's external calls port; "
                f"the message store {self._store.name} does not provide it"
            )
        try:
            await port.find(f"snodra-probe:{uuid.uuid4().hex}")
        except StoreUnsupported as error:
            raise ConfigurationError(
                f"{named} needs the message store's external calls port; "
                f"the message store {self._store.name} does not provide it ({error})"
            ) from error
        except Exception as error:
            raise ConfigurationError(
                f"{named} could not read the external calls port of {self._store.name}: {error}"
            ) from error

    def _start_store_background(self) -> None:
        """Starts the message store's own work, when the store implements the lifecycle."""
        if self._store is None or not isinstance(self._store, StoreLifecycle):
            return
        self._event_tasks.append(
            asyncio.create_task(self._run_store_background(self._store), name="snodra:store-background")
        )

    async def _run_store_background(self, lifecycle: StoreLifecycle) -> None:
        """Runs the store's background work; its failure is logged while the app keeps running."""
        try:
            await lifecycle.background()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.error("the message store's background work failed", exc_info=True)

    def _check_event_startup(self) -> None:
        """Refuses event handlers without the stores they need, naming the missing add-on, and a reset handler whose
        processor runs nothing.

        A service that only publishes is not visible here (the app cannot know that it publishes): its first
        :meth:`EventBus.publish` fails naming the missing add-on. Commands, queries and subscription queries need
        neither store.
        """
        processors = self._events.processors()
        definitions = self._sagas.definitions()
        for processor in self._events.reset_processors():
            if processor in processors or (processor == DEFAULT_PROCESSOR and definitions):
                continue
            labels = ", ".join(handler.label for handler in self._events.reset_handlers(processor))
            where = "no event handler and no saga" if processor == DEFAULT_PROCESSOR else "no event handler"
            raise ConfigurationError(
                f"reset handler {labels} belongs to processor '{processor}', which has {where} in this service: "
                "it would never run. Register an event handler of that processor (or a saga for default), or remove it"
            )
        if not processors and not definitions:
            return
        if processors:
            first = min(type_ for processor in processors for type_ in self._events.types(processor))
        else:
            first = definitions[0].event_types[0] if definitions[0].event_types else definitions[0].name
        if self._store is None:
            raise ConfigurationError(
                f"the event handler for {first} needs a message store: pass store= to App "
                "(snodra.MemoryStore runs the in-memory one, not durable: tests and local runs)"
            )
        if self._event_store is None:
            raise ConfigurationError(
                f"the event handler for {first} needs an event store: pass event_store= to App "
                "(snodra.MemoryEventStore runs the in-memory one, not durable: tests and local runs)"
            )

    def _build_processors(self) -> Processors | None:
        """The event processors this instance runs, or ``None`` when it runs none (no handler, or consuming is off)."""
        if not self._settings.consumer_enabled or self._store is None or self._event_store is None:
            return None
        if not self._events.processors() and not self._sagas.definitions():
            return None
        return Processors(
            service=self._settings.subscription_prefix or self._settings.service_name,
            store=self._store,
            events=self._event_store,
            registry=self._events,
            codec=self._codec,
            settings=self._settings,
            timings=self._timings,
            clock=self._clock,
            letters=self._dead_letters,
            sagas=self._saga_runtime,
            telemetry=self._telemetry,
        )

    def _build_saga_runtime(self) -> SagaRuntime | None:
        if not self._sagas.definitions():
            return None
        assert self._store is not None  # checked by _check_event_startup
        assert self._event_store is not None  # checked by _check_event_startup
        local = self._sender.local
        return SagaRuntime(
            self._sagas,
            self._store,
            self._codec,
            clock=self._clock,
            timings=self._timings,
            command_response=(lambda type_: None) if local is None else local.command_response_version,
            telemetry=self._telemetry,
        )

    def _build_local_dispatch(self) -> None:
        """The local dispatch and the ingress of events from outside, when the app has a message store."""
        if self._store is None:
            return
        self._local_events = LocalEventDispatcher(
            store=self._store,
            registry=self._events,
            codec=self._codec,
            sagas=self._saga_runtime,
            clock=self._clock,
        )
        self._ingress = ExternalEventIngress(self._local_events, self._store.processed, self._codec, clock=self._clock)

    async def _check_store_ports(self) -> None:
        """A level-3 service (one with event handlers or sagas) needs the message store's processor-control port and,
        in dead-letter mode ``collection``, its dead-letter port: a missing or unsupported port fails the startup naming
        the port and the store, never falling back to running unpaused or acknowledging what should be parked."""
        if self._store is None:
            return
        if not self._events.processors() and not self._sagas.definitions():
            return
        store = self._store
        try:
            store.control  # noqa: B018 (the port's property may be missing or raise)
        except (AttributeError, StoreUnsupported) as error:
            raise ConfigurationError(
                f"the message store {store.name!r} has no processor-control port ({_port_cause(error)}); the event "
                "processors' pause, resume and reset need it: use a store that has it"
            ) from error
        if self._settings.dead_letter_mode != COLLECTION:
            return
        try:
            letters = store.dead_letters
        except (AttributeError, StoreUnsupported) as error:
            raise ConfigurationError(
                f"the message store {store.name!r} has no dead-letter port ({_port_cause(error)}); dead-letter mode "
                "collection (the default) needs it: use a store that has it, or the mode event-store or log"
            ) from error
        try:
            await letters.count()
        except (AttributeError, StoreUnsupported) as error:
            raise ConfigurationError(
                f"the message store {store.name!r} has no dead-letter port ({_port_cause(error)}); dead-letter mode "
                "collection (the default) needs it: use a store that has it, or the mode event-store or log"
            ) from error

    def _check_source_startup(self) -> None:
        """Refuses external sources without a message store, naming the first source."""
        if self._source_registrations and self._store is None:
            first = next(iter(self._source_registrations))
            raise ConfigurationError(
                f"the external source {first!r} needs a message store: pass store= to App "
                "(snodra.MemoryStore runs the in-memory one, not durable: tests and local runs)"
            )

    def _start_sources(self) -> None:
        """Starts one reader per external source, with the event processors."""
        if not self._source_registrations:
            return
        assert self._local_events is not None  # a message store is there: checked by _check_source_startup
        self._sources = ExternalSources(
            self._source_registrations,
            local=self._local_events,
            codec=self._codec,
            max_attempts=self._settings.consumer_max_attempts,
            backoff=self._timings.event_handler_backoff,
            resubscribe_min=self._timings.event_resubscribe_min,
            resubscribe_max=self._timings.event_resubscribe_max,
            resubscribe_stable=self._timings.event_resubscribe_stable,
        )
        self._sources.start()

    def _processor_statuses(self) -> list[hub_pb2.ProcessorStatus]:
        """One status per started processor (none when this instance runs none), never blocking."""
        return [] if self._processors is None else self._processors.statuses()

    def _start_events(self) -> None:
        """Starts the outbox relay, when its stores are there (the processors started in :meth:`start`), and the
        sampling of the processors' gauges for a telemetry the app was given."""
        if self._store is None or self._event_store is None:
            return
        if self._processors is not None and self._telemetry_given:
            self._event_tasks.append(
                asyncio.create_task(self._sample_processor_gauges(self._processors), name="snodra:processors:gauges")
            )
        if self._settings.outbox_enabled:
            relay = OutboxRelay(
                self._store.outbox,
                self._event_store,
                OutboxSettings(
                    source=self._settings.events_source,
                    service=self._settings.service_name,
                    poll_interval=self._settings.outbox_poll_interval,
                    batch_size=self._settings.outbox_batch_size,
                    max_attempts=self._settings.outbox_max_attempts,
                    lease=self._settings.outbox_lease,
                ),
                clock=self._clock,
                telemetry=self._telemetry,
                count_interval=self._timings.gauge_sample,
            )
            self._relay = relay
            self._event_tasks.append(relay.start())
        if self._saga_runtime is not None:
            assert self._store is not None
            assert self._local_events is not None
            # Asked once: only a telemetry that wants the saga gauges makes the library count in the store.
            counts_sagas = self._telemetry.counts_sagas
            self._notice_dispatcher = NoticeDispatcher(
                local=self._local_events, codec=self._codec, telemetry=self._telemetry
            )
            self._saga_dispatch = SagaDispatchRelay(
                store=self._store,
                sender=self._sender,
                codec=self._codec,
                notice=self._notice_dispatcher.dispatch,
                clock=self._clock,
                timings=self._timings,
                telemetry=self._telemetry,
            )
            self._event_tasks.append(self._saga_dispatch.start())
            self._deadlines = DeadlineScheduler(
                deadlines=self._store.sagas.deadlines,
                sagas=self._saga_runtime,
                clock=self._clock,
                timings=self._timings,
                counts_overdue=counts_sagas,
            )
            self._event_tasks.append(self._deadlines.start())
            if counts_sagas:
                sampler = SagaGaugeSampler(
                    self._store,
                    [definition.name for definition in self._sagas.definitions()],
                    self._timings.saga_gauge_sample,
                )
                self._saga_gauges = sampler
                self._event_tasks.append(asyncio.create_task(sampler.run(), name="snodra:saga-gauges"))

    async def _stop_events(self, budget: float) -> None:
        """Cancels the outbox relay, the processors, the external sources, their control workers and the store's work,
        and waits for them to end within ``budget`` seconds."""
        tasks = self._event_tasks
        self._event_tasks = []
        if self._saga_dispatch is not None:
            self._saga_dispatch.stop()
        if self._deadlines is not None:
            self._deadlines.stop()
        if self._processors is not None:
            await self._processors.stop()
            tasks = tasks + self._processors.tasks()
        if self._sources is not None:
            tasks = tasks + self._sources.tasks()
        tasks = tasks + self._control.tasks() + self._admin_calls.close()
        for task in tasks:
            task.cancel()
        if not tasks:
            return
        try:
            async with asyncio.timeout(budget):
                outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        except TimeoutError:
            log.warning("the event tasks did not stop within %s: leaving them behind", duration_text(budget))
            return
        for outcome in outcomes:
            if isinstance(outcome, Exception):
                log.error("an event task ended with an error: %s", outcome)

    async def ready(self, timeout: float | None = None) -> None:  # noqa: ASYNC109 (the API takes a timeout)
        """Returns once **every** hub acknowledged this instance's registration; ``TimeoutError`` after ``timeout``.

        One hub being enough to serve is not enough here: while a configured hub is down, the wait runs to its timeout
        although the instance is reachable through the others (``hub_ids()`` tells that). A hub that refuses the
        registration while waiting ends it at once with :class:`~snodra.RegistrationRejected`, whose ``rejection`` is
        the hub, its code and its reason (a token failure included). Parked duplicate addresses and drained DNS targets
        are not kept and are not waited for. Without a hub (``Settings.hub_enabled=False``), and once the app was shut
        down, the wait fails at once with ``RuntimeError``: nothing can ever acknowledge the registration. Call it after
        :meth:`start`: before it nothing has connected yet, so it waits to ``timeout``.

        A refusal kept from an attempt a hub has since acknowledged is cleared when this instance processes that ack;
        a call made in that window can report the previous refusal."""
        async with asyncio.timeout(timeout):
            await self._pool.ready()

    async def run(self) -> None:
        """Starts, serves until SIGTERM or SIGINT (where the event loop takes signal handlers), a ``shutdown`` from
        elsewhere or the cancellation of the task, then shuts down (``shutdown(15.0)``). A cancelled ``run`` ends
        cancelled: the unexpected error that crashed a connection is then only logged (at error level, when it
        happened); after a signal it is raised, as by ``shutdown``."""
        await self.start()
        loop = asyncio.get_running_loop()
        previous: dict[signal.Signals, Any] = {}
        for sig in (signal.SIGTERM, signal.SIGINT):
            before = signal.getsignal(sig)
            try:
                loop.add_signal_handler(sig, self._stop.set)
            except (NotImplementedError, RuntimeError, ValueError):  # Windows, or not the main thread
                continue
            previous[sig] = before
        propagating = False
        try:
            await self._stop.wait()
        except BaseException:
            propagating = True
            raise
        finally:
            for sig, before in previous.items():
                loop.remove_signal_handler(sig)
                # The handler found is restored, the default one too; None is a handler installed outside Python,
                # which signal.signal cannot reinstall: the default stays then.
                if before is not None:
                    signal.signal(sig, before)
            await self._shutdown(15.0, raise_crash=not propagating)
            await self._down.wait()  # a shutdown that another task started

    async def shutdown(self, timeout: float = 15.0) -> None:  # noqa: ASYNC109 (the API takes a timeout)
        """Leaves the hubs in order and stops every connection, within ``timeout``: a ``Register`` with no types on
        every live stream (its ack awaited for at most 1 s), then a clean ``ReplyEnd`` on every subscription target this
        instance serves (so their subscribers hear them end before the stream is gone), then the handlers in flight
        drained (awaited for at most 5 s, then cancelled and never awaited again), then each stream half-closed and its
        end awaited (at most 2 s). After that order — the empty ``Register``, the subscription ends, the handler drain
        and the stream closes — the event phase cancels the outbox relay, the event processors, the external sources,
        the control workers and the message store's background work and awaits them for at most ``timeout``; a task
        that ignores its cancellation is left behind with a warning. That bound is the event phase's own, in addition
        to the hub leave's, so the call can spend up to about twice ``timeout`` before the connection close phases. A
        handler still running when ``timeout`` is reached is cancelled and left behind: one warning names it. A second
        call returns at once. The handlers being
        drained can still send commands and queries, and a stream lost meanwhile is opened again with no types (no new
        work arrives on it); once the drain is over nothing is sent: a call fails as :class:`NeverSent`, and one still
        waiting for its answer as :class:`OutcomeUnknown` ("hub connection stopped").

        The unexpected error that crashed a connection (a library bug, logged at error level when it happened) is
        raised here once everything is stopped, unless another exception or a cancellation is already propagating
        out of the shutdown: that one is never replaced."""
        await self._shutdown(timeout, raise_crash=True)

    async def _shutdown(self, budget: float, *, raise_crash: bool) -> None:
        if self._shutting_down:
            return
        self._shutting_down = True
        self._admin_calls.refuse()  # no new administration call; the ones in flight are cancelled with the event tasks
        self._stop.set()
        propagating = False
        try:
            try:
                if self._started:
                    try:
                        async with asyncio.timeout(budget):
                            await self._pool.leave(
                                drain=lambda: self._dispatcher.drain(self._timings.handler_drain),
                                end_subscriptions=self._dispatcher.end_subscriptions,
                            )
                    except TimeoutError:
                        log.warning("Leaving the hubs took longer than %s: the streams are cut", duration_text(budget))
            finally:
                # After the empty Register, the subscription ends, the handler drain and the stream closes: the event
                # tasks and the store's background work run through the hub's own steps (a drained handler may still
                # publish), and stop last within the shutdown budget.
                await self._stop_events(budget)
        except BaseException:
            propagating = True
            raise
        finally:
            self._dispatcher.abandon()  # the handlers the drain did not reach: cancelled, never awaited
            try:
                await self._pool.close()
            except Exception:
                if raise_crash and not propagating:
                    raise
                log.debug("A connection crashed (logged when it happened); not raised over what propagates")
            finally:
                try:
                    # The streams are gone: no notice comes any more.
                    await self._notices.close(NOTICE_DRAIN_TIMEOUT)
                finally:
                    await self._close_identity()

    async def _close_identity(self) -> None:
        """The JWKS fetch and the token work, then the shutdown is over."""
        try:
            await self._identity.close()  # a JWKS fetch still running ends here
        finally:
            try:
                if self._credentials is not None:
                    await self._credentials.close()  # and a token fetch or renewal
            finally:
                self._down.set()

    async def __aenter__(self) -> App:
        await self.start()
        return self

    async def __aexit__(self, exc_type: type[BaseException] | None, *exc: object) -> None:
        """Shuts down (``shutdown(15.0)``); the unexpected error that crashed a connection is raised only when the
        block ended without an exception: the block's own exception is never replaced (the crash was logged at error
        level when it happened)."""
        await self._shutdown(15.0, raise_crash=exc_type is None)

    def _connections(self) -> list[HubConnection]:
        """The hub connections (for tests)."""
        return list(self._pool.connections)


class CommandBus:
    """Sends commands: :meth:`send`. Get it as :attr:`App.commands`."""

    def __init__(self, app: App) -> None:
        self._app = app

    @overload
    async def send(
        self,
        command: object,
        result: None = None,
        *,
        routing_key: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 (the API takes a timeout)
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> None: ...
    @overload
    async def send(
        self,
        command: object,
        result: type[R],
        *,
        routing_key: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 (the API takes a timeout)
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> R: ...
    async def send(
        self,
        command: object,
        result: type[R] | None = None,
        *,
        routing_key: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 (the API takes a timeout)
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> R | None:
        """Sends a command (an instance of a ``@message_type`` class) through a hub to the service that handles its
        type, and returns the answer decoded as ``result`` (None without a ``result``: the answer is not read).

        ``routing_key``: commands of a type with the same key go to the same instance. ``timeout`` (seconds) is sent
        as ``Request.timeout_ms`` (else ``Settings.request_timeout``; without one, or with a ``timeout`` of 0 or less,
        the hub applies its own), and bounds how long the call waits for a hub: without one,
        ``Settings.request_timeout``, else 5 s. ``priority``: ``Request.priority`` (else ``Settings.priorities``, else
        0). ``retry``: a :class:`RetryPolicy` (else ``Settings.retry``; ``False``: none). ``headers``: the
        call's own request headers; the names the library sets itself (``authorization``, ``traceparent``,
        ``tracestate``, ``correlationId``, ``correlation-id``, in any letter case) raise :class:`ReservedHeader` before
        anything is sent. The request carries the ``correlationId`` of the request being handled (its id when it has
        none, a new UUID outside any handling), its valid ``traceparent``, and its ``authorization`` unless
        ``Settings.forward_jwt`` is off.

        A command of a type this instance has a command handler for is answered in-process, without a hub (unless
        ``Settings.always_route_through_hub``): through the handler's guard, with the headers and the caller a request
        through the hub would carry, and the same errors; its routing key, priority, timeout and retry do not apply,
        and a cancellation of the caller cancels the handler.

        Raises :class:`NeverSent` when no hub took the request (the handler never ran: sending it again is safe),
        :class:`OutcomeUnknown` when the hub stream broke after the request was written (the handler may have run),
        :class:`HubError` for an error code from the hub or the handler (``TIMEOUT`` also when no answer came
        within the hub's bound for the request plus 1 s), ``DecodeError`` when the answer is not a ``result``. A
        cancellation of the caller (``asyncio.timeout``, a task group) stays ``asyncio.CancelledError``."""
        if in_saga_handler():
            raise ConfigurationError(
                "App.commands.send cannot be used inside a saga handler: use SagaContext.send to record the command in "
                "the saga's transaction"
            )
        return await self._app._sender.call(  # type: ignore[return-value]
            command,
            result,
            "command",
            routing_key=routing_key,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )


class QueryBus:
    """Sends queries: a point query (:meth:`send`), a scatter-gather (:meth:`scatter_gather`,
    :meth:`scatter_gather_stream`), a streaming query (:meth:`stream`) and a subscription query (:meth:`subscribe`).
    Get it as :attr:`App.queries`."""

    def __init__(self, app: App) -> None:
        self._app = app

    async def send(
        self,
        query: object,
        result: type[R],
        *,
        routing_key: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109 (the API takes a timeout)
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> R:
        """Sends a point query through a hub to an instance that handles its type and returns the answer decoded as
        ``result``; the options and the errors are those of :meth:`CommandBus.send` (the hub ignores the routing key of
        a query). A retry policy also retries a query after an unknown outcome. A query of a type this instance has a
        query handler for is answered in-process, as :meth:`CommandBus.send` answers a command."""
        return await self._app._sender.call(  # type: ignore[return-value]
            query,
            result,
            "query",
            routing_key=routing_key,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )

    async def scatter_gather(
        self,
        query: object,
        result: type[R],
        *,
        max_results: int = 0,
        timeout: float | None = None,  # noqa: ASYNC109 (the API takes a timeout)
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> Gathered[R]:
        """Sends a scatter-gather: the query goes to every live instance of every service that owns its type (a shared
        type; on an exclusive type every instance of its owner), and every answer comes back as a :class:`Part`, in
        arrival order, until the hub's end. Partial answers are answers: a gather where some targets failed or did
        not answer in time succeeds, and :class:`Gathered` says what was missing.

        ``max_results`` ends the gather after that many successful parts (0: no limit; the hub cancels the targets
        still working). ``timeout`` is the deadline of the whole gather: the targets that have not answered by then
        are counted in ``timed_out``. ``timeout``, ``priority``, ``headers`` and ``retry`` are those of
        :meth:`CommandBus.send`; a retry sends a new gather, which collects its own parts. A gather always goes through
        a hub, also when this instance handles the type.

        A target's failure is a part with an ``error`` (:class:`HubError`), and so is an answer that does not decode as
        ``result`` (:class:`DecodeError`). The gather itself fails with :class:`HubError` (``NO_HANDLER`` when the
        type has no live target, ``INVALID_REQUEST`` for a command type or a subscription type, ``TIMEOUT`` when the
        hub's end did not come within its bound for the gather plus 1 s), :class:`NeverSent` or
        :class:`OutcomeUnknown` (the hub stream broke before the end: the parts received are dropped). A cancellation
        of the caller stays ``asyncio.CancelledError``."""
        return await gather(
            self._app._sender,
            query,
            result,
            max_results=max_results,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )

    def scatter_gather_stream(
        self,
        query: object,
        result: type[R],
        *,
        max_results: int = 0,
        timeout: float | None = None,
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> GatherStream[R]:
        """:meth:`scatter_gather` read as the parts arrive: ``async with app.queries.scatter_gather_stream(query,
        Item) as parts: async for part in parts`` yields every target's :class:`Part` in arrival order until the hub's
        end. Nothing is sent until the block is entered; the options are those of :meth:`scatter_gather`. A failure of
        the whole gather is raised from the loop after the parts before it; the retry policy applies until the first
        part arrives. See :class:`GatherStream`."""
        return scatter_gather_stream(
            self._app._sender,
            query,
            result,
            max_results=max_results,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )

    def stream(
        self,
        query: object,
        item: type[R],
        *,
        initial_credit: int | None = None,
        max_results: int = 0,
        timeout: float | None = None,
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> Stream[R]:
        """A streaming query: ``async with app.queries.stream(query, Item) as items: async for item in items`` reads the
        items a streaming handler produces, one at a time. Nothing is sent until the block is entered; leaving it early
        (a ``break``, an exception, a cancellation) cancels the stream on the hub.

        ``initial_credit`` is the window: how many parts the handler may send ahead of the caller (None or 0: 64); the
        library grants ``max(1, window // 2)`` more each time that many items were consumed. ``max_results`` ends the
        stream after that many parts at the hub (0: until the handler completes). ``timeout`` is the stream's idle
        timeout (``Request.timeout_ms``): the longest the hub waits for the next part, not a bound on the whole stream;
        ``priority``, ``headers`` and ``retry`` are those of :meth:`CommandBus.send`, and a retry applies only before
        the first part, sending the caller's idle timeout whole on every attempt. A stream always goes through a hub,
        also when this instance handles the type.

        The items are the handler's parts decoded as ``item`` (``DecodeError`` for one that does not). A stream the hub
        ends with an error fails as :meth:`CommandBus.send` fails with that code; one that lost parts fails as
        :class:`LostParts`; one whose hub stream broke after a part as :class:`OutcomeUnknown` (:class:`NeverSent` when
        no hub took the request); one that waited for a frame longer than the hub's bound for the stream plus 1 s (twice
        the bound for the first part, which the hub may hold in its queue) as :class:`HubError` (``TIMEOUT``), and the
        stream is cancelled. A cancellation of the caller stays ``asyncio.CancelledError``."""
        return stream(
            self._app._sender,
            query,
            item,
            initial_credit=initial_credit,
            max_results=max_results,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )

    def subscribe(
        self,
        query: object,
        initial: type[IN],
        update: type[U],
        *,
        initial_credit: int | None = None,
        max_results: int = 0,
        timeout: float | None = None,
        priority: int | None = None,
        headers: Mapping[str, str] | None = None,
        retry: RetryPolicy | Literal[False] | None = None,
    ) -> Subscription[IN, U]:
        """A subscription query: ``async with app.queries.subscribe(query, Initial, Update) as sub`` waits for the
        initial result, kept as ``sub.initial``, and ``async for update in sub`` reads the updates the handler
        instance(s) push. Nothing is sent until the block is entered; leaving it early (a ``break``, an exception, a
        cancellation) cancels the subscription on the hub. A subscription always goes through a hub, also when this
        instance handles the type.

        ``initial_credit`` is the window: how many parts (the initial result included) the hub may relay before the
        caller consumed any (None or 0: 64); the library grants ``max(1, window // 2)`` more each time that many parts
        were consumed, the initial result counting as one. ``max_results`` ends the subscription after that many updates
        at the hub (0: until the handlers complete; the initial result does not count). ``timeout`` bounds the initial
        result only (queue wait plus handler): a quiet subscription is never timed out. ``priority``, ``headers`` and
        ``retry`` are those of :meth:`CommandBus.send`, and a retry applies only until the initial result, each attempt
        sending what is left of the caller's budget.

        The updates are the parts decoded as ``update`` (``DecodeError`` for one that does not). A subscription the hub
        ends with an error fails as :meth:`CommandBus.send` fails with that code; one that lost parts fails as
        :class:`LostParts`; one whose hub stream broke after its initial result fails as :class:`OutcomeUnknown`
        (:class:`NeverSent` when no hub took the request); one whose initial result did not come within the hub's bound
        for the request plus 1 s fails as :class:`HubError` (``TIMEOUT``) and is cancelled. A cancellation of the caller
        stays ``asyncio.CancelledError``."""
        return subscribe(
            self._app._sender,
            query,
            initial,
            update,
            initial_credit=initial_credit,
            max_results=max_results,
            timeout=timeout,
            priority=priority,
            headers=headers,
            retry=retry,
        )


class EventBus:
    """Publishes events through the outbox: :meth:`publish`. Get it as :attr:`App.events`."""

    def __init__(self, app: App) -> None:
        self._app = app

    async def publish(self, event: object, *, key: str | None = None) -> None:
        """Builds the event and appends it to the service's outbox, in the caller's transaction.

        The type is the event class's ``@message_type`` name, the id a fresh UUID, the key ``key``, the timestamp its
        creation time, and the seven headers of
        https://snodra.damoreira.com/docs/library-authors/messages/ (Event headers): ``type``, ``id``,
        ``correlationId``, ``timestamp``, ``source``, ``userId`` and, when the work that publishes carries one,
        ``traceparent``. The append joins the transaction bound to the current context
        (``async with store.transaction():`` or an add-on's own transaction helper), so the event commits with the
        service's writes or not at all; the relay in every instance publishes it to the event store afterwards, at
        least once.

        ``userId`` is the verified caller's subject for a command or a query, and the ``userId`` of the event being
        handled inside an event handler; a token itself never crosses into an event. An event published while handling
        another message carries that message's correlation id and trace context. Outside any handling the correlation
        id is a fresh UUID, the ``userId`` is empty and there is no ``traceparent``.

        Publishing needs the message store (``store=``) and the event store (``event_store=``): the first publish
        fails naming the missing add-on, since a service that only handles commands cannot be told apart from one that
        publishes at startup. Raises :class:`ConfigurationError` in that case, ``TypeError`` for an event that is not a
        ``@message_type`` class and :class:`~snodra._store.InvalidMessage` for a payload no store may hold.
        """
        if in_saga_handler():
            raise ConfigurationError(
                "App.events.publish cannot be used inside a saga handler: use SagaContext.publish to record the event "
                "in the saga's transaction"
            )
        if self._app._store is None:
            raise ConfigurationError(PUBLISH_NEEDS_STORE)
        if self._app._event_store is None:
            raise ConfigurationError(PUBLISH_NEEDS_EVENT_STORE)
        entry = outbox_entry(
            event,
            key=key,
            seq=next(self._app._outbox_seq),
            codec=self._app._codec,
            telemetry=self._app._telemetry,
            created_at_ms=self._app._clock(),
        )
        await self._app._store.outbox.append(entry)


class ProcessorControl:
    """Pauses and resumes the service's event processors from code. Get it as :attr:`App.processor_control`."""

    def __init__(self, app: App) -> None:
        self._app = app

    async def pause(self, processor: str) -> None:
        """Pauses ``processor`` on every instance: the pause is written to the message store (paused by ``local``),
        then applied here; the other instances follow within a control poll. The subscription is kept and stops
        delivering; the status reads paused. Idempotent.

        Raises ``RuntimeError`` before :meth:`App.start` and after :meth:`App.shutdown`, and :class:`~snodra.NotRunHere`
        for a processor this instance does not run. The store write is bounded at 5 seconds (``TimeoutError``); the
        app's shutdown waits for a pause in flight or cancels it."""
        processors = self._app._running_processors(processor, "processor_control.pause")
        await self._app._admin_calls.run("processor_control.pause", lambda: processors.pause(processor))

    async def resume(self, processor: str) -> None:
        """Resumes ``processor`` on every instance: the stored pause is cleared, then this instance delivers again
        from where it stopped. Idempotent; refused as :meth:`pause` is."""
        processors = self._app._running_processors(processor, "processor_control.resume")
        await self._app._admin_calls.run("processor_control.resume", lambda: processors.resume(processor))


def _settings_timings(settings: Settings) -> Timings:
    """The shipped timings with the settings' own clocks applied: the status period, the saga stage's attempts, the
    dispatch relay (its attempts also bound a failure notice's deliveries), the deadline scheduler and the external-call
    lease."""
    return replace(
        DEFAULT_TIMINGS,
        status_interval=settings.status_interval,
        saga_stage_max_attempts=settings.sagas_max_attempts,
        saga_dispatch_poll=settings.sagas_relay_poll_interval,
        saga_dispatch_lease=settings.sagas_relay_lease,
        saga_dispatch_max_attempts=settings.sagas_relay_max_attempts,
        saga_notice_max_attempts=settings.sagas_relay_max_attempts,
        saga_dispatch_initial_backoff=settings.sagas_relay_initial_backoff,
        saga_dispatch_max_backoff=settings.sagas_relay_max_backoff,
        saga_dispatch_send_timeout=settings.sagas_relay_send_timeout,
        deadline_poll=settings.deadlines_poll_interval,
        deadline_lease=settings.deadlines_lease,
        external_call_lease=settings.external_calls_lease,
    )


def _check_store_retentions(store: MessageStore | None, settings: Settings) -> None:
    """Refuse a store retention that does not outlive the lease it guards (writing-a-library.md, Leases and
    retentions)."""
    if store is None or not isinstance(store, RetentionReporter):
        return
    retentions: StoreRetentions = store.retentions()
    for retention, lease, retention_name, lease_name in (
        (
            retentions.external_calls,
            settings.external_calls_lease,
            "SNODRA_EXTERNAL_CALLS_RETENTION_MS",
            "SNODRA_EXTERNAL_CALLS_LEASE_MS",
        ),
        (
            retentions.sagas_dispatch,
            settings.sagas_relay_lease,
            "SNODRA_SAGAS_DISPATCH_RETENTION_MS",
            "SNODRA_SAGAS_RELAY_LEASE_MS",
        ),
    ):
        if retention > 0 and retention <= lease:
            raise ConfigurationError(
                f"{retention_name} must be longer than {lease_name}: {duration_text(retention)} is not longer than "
                f"{duration_text(lease)}"
            )


def _port_cause(error: BaseException) -> str:
    text = str(error)
    return f"{type(error).__name__}: {text}" if text else type(error).__name__
