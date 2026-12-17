"""The MongoDB message store: the core's message-store ports over the service's own MongoDB database.

The store keeps the shared collections and document fields the published
`MongoDB layout <https://snodra.damoreira.com/docs/library-authors/mongodb-layout/>`_ fixes, so documents written by
another Snodra library stay readable without a migration:

- Ten collections, fixed names: ``outbox``, ``processed_events``, ``dead_letters``, ``processor_control``,
  ``external_calls``, ``sagas``, ``saga_dispatch``, ``saga_dispatch_leases``, ``deadlines`` and ``saga_failures``.
- A replica set: the store's transactions are MongoDB multi-document transactions on a client session, which MongoDB
  runs only on a replica set (a single-node one is enough).
- The schema is the indexes. :meth:`MongoStore.init_schema` creates every index and TTL index idempotently, which also
  creates the collections a transaction writes to before the first transaction does.

Every message-store port is implemented in the collections and document shapes the layout fixes: the outbox, the
processed-event markers, the dead letters, the processor control state, the external-call records and the saga
records. The external-call writes commit outside the caller's transaction; the saga records join its session.

Every operation joins the transaction bound to the current context (``async with store.transaction()``) or runs in a
write of its own, never in another operation's transaction. A service that already runs a MongoDB transaction binds
its session with :meth:`MongoStore.transaction` (``session=``), and a handler asks for it with
:meth:`MongoStore.session`. A claim, a marker's existence check, the marks and a purge are writes of their own that
commit on their own.

Times the store sets itself (an entry's sending and failure, a claim's lease) are the application's clock
(:meth:`MongoStore.use_clock`), never the database's. MongoDB has no notification the add-on listens on, so the outbox
relay polls and :meth:`OutboxStore.on_append` registers nothing.

See https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/.
"""

from __future__ import annotations

import asyncio
import builtins
import json
import logging
import math
import os
import re
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractAsyncContextManager, suppress
from contextvars import Token
from dataclasses import dataclass, field, fields
from datetime import UTC, datetime, timedelta
from typing import Any, Final
from urllib.parse import unquote

from bson import Int64
from pymongo import AsyncMongoClient, IndexModel, ReturnDocument
from pymongo.asynchronous.client_session import AsyncClientSession
from pymongo.asynchronous.collection import AsyncCollection
from pymongo.asynchronous.database import AsyncDatabase
from pymongo.errors import DuplicateKeyError, OperationFailure, PyMongoError
from snodra import (
    RESET_KIND,
    AppendListener,
    Association,
    ConfigurationError,
    Conflict,
    ControlOperation,
    DeadLetter,
    DeadLetterError,
    DeadLetterReason,
    DeadLetterStore,
    DeadLetterSummary,
    DeadlineDocument,
    DeadlineStatus,
    DispatchFailure,
    DispatchKind,
    ExternalCall,
    ExternalCallStatus,
    ExternalCallStore,
    FailureReason,
    InvalidMessage,
    Locked,
    MessageStoreFailed,
    OutboxEntry,
    OutboxStore,
    Parked,
    ProcessedMarker,
    ProcessedStore,
    ProcessorControlState,
    ProcessorControlStore,
    ReplayRange,
    SagaDispatchDocument,
    SagaDocument,
    SagaFailureDocument,
    SagaStores,
    StoreLifecycle,
    StoreRetentions,
    Tx,
    bind_transaction,
    check_outbox_payload,
    current_transaction,
    duration_text,
    duration_text_ms,
    env,
    now_ms,
    unbind_transaction,
)

log = logging.getLogger(__name__)

NAME: Final = "mongo"
"""The store's name, as every Snodra MongoDB add-on reports it."""

OUTBOX_COLLECTION: Final = "outbox"
PROCESSED_COLLECTION: Final = "processed_events"
DEAD_LETTERS_COLLECTION: Final = "dead_letters"
CONTROL_COLLECTION: Final = "processor_control"
EXTERNAL_COLLECTION: Final = "external_calls"
SAGAS_COLLECTION: Final = "sagas"
SAGA_DISPATCH_COLLECTION: Final = "saga_dispatch"
SAGA_LEASES_COLLECTION: Final = "saga_dispatch_leases"
DEADLINES_COLLECTION: Final = "deadlines"
SAGA_FAILURES_COLLECTION: Final = "saga_failures"

COLLECTIONS: Final = (
    OUTBOX_COLLECTION,
    PROCESSED_COLLECTION,
    DEAD_LETTERS_COLLECTION,
    CONTROL_COLLECTION,
    EXTERNAL_COLLECTION,
    SAGAS_COLLECTION,
    SAGA_DISPATCH_COLLECTION,
    SAGA_LEASES_COLLECTION,
    DEADLINES_COLLECTION,
    SAGA_FAILURES_COLLECTION,
)
"""The ten collections of the layout, in the layout's order."""

DEFAULT_OUTBOX_RETENTION: Final = 7 * 86_400.0
DEFAULT_IDEMPOTENCY_RETENTION: Final = 30 * 86_400.0
DEFAULT_EXTERNAL_CALLS_RETENTION: Final = 30 * 86_400.0
DEFAULT_SAGAS_ENDED_RETENTION: Final = 30 * 86_400.0
DEFAULT_SAGAS_DISPATCH_RETENTION: Final = 7 * 86_400.0
DEFAULT_DEADLINES_RETENTION: Final = 7 * 86_400.0
DEFAULT_SAGAS_FAILED_RETENTION: Final = 30 * 86_400.0
"""The layout's retention defaults, in seconds."""

MAX_TTL_SECONDS: Final = 2**31 - 1
"""The largest TTL a MongoDB index takes (an ``int``)."""

WRITE_CONFLICT: Final = 112
DUPLICATE_KEY: Final = 11_000
TRANSIENT_TRANSACTION: Final = "TransientTransactionError"

_EPOCH: Final = datetime(1970, 1, 1)


@dataclass(frozen=True, slots=True)
class MongoConfig:
    """How the store reaches its database and how long it keeps what the retentions let go.

    ``url`` is the MongoDB connection string (``mongodb://...`` or ``mongodb+srv://...``) and ``database`` the
    service's own database, which holds the shared collections. The URL is required unless the store is given a client
    it already owns; the database is always required (:meth:`from_env` takes the URI's when the variable is unset).
    The retentions follow the shared names (``outbox_retention``, ``idempotency_retention``,
    ``external_calls_retention``, ``sagas_ended_retention``, ``sagas_dispatch_retention``, ``sagas_failed_retention``,
    ``deadlines_retention``); each becomes a TTL index, so it is at most 2^31-1 s. The retentions are in seconds; a TTL
    index takes whole seconds, so a fraction of one is floored."""

    url: str = field(repr=False)
    database: str
    outbox_retention: float = DEFAULT_OUTBOX_RETENTION
    idempotency_retention: float = DEFAULT_IDEMPOTENCY_RETENTION
    external_calls_retention: float = DEFAULT_EXTERNAL_CALLS_RETENTION
    sagas_ended_retention: float = DEFAULT_SAGAS_ENDED_RETENTION
    sagas_dispatch_retention: float = DEFAULT_SAGAS_DISPATCH_RETENTION
    deadlines_retention: float = DEFAULT_DEADLINES_RETENTION
    sagas_failed_retention: float = DEFAULT_SAGAS_FAILED_RETENTION

    def __post_init__(self) -> None:
        url = self.url.strip()
        database = self.database.strip()
        if not database:
            raise ConfigurationError(
                "the MongoDB message store needs a database (MongoConfig.database, SNODRA_STORE_MONGO_DATABASE, or the "
                "database SNODRA_STORE_MONGO_URI names)"
            )
        for name, variable in RETENTION_VARIABLES:
            value = getattr(self, name)
            if not math.isfinite(value) or value <= 0:
                shown = duration_text(value) if math.isfinite(value) else repr(value)
                raise ConfigurationError(
                    f"the MongoDB message store needs a finite, positive {name} ({variable}), has {shown}"
                )
            if math.floor(value) > MAX_TTL_SECONDS:
                raise ConfigurationError(
                    f"the MongoDB message store needs a {name} ({variable}) of at most "
                    f"{duration_text_ms(MAX_TTL_SECONDS * 1000)} (a TTL index's bound), has {duration_text(value)}"
                )
        object.__setattr__(self, "url", url)
        object.__setattr__(self, "database", database)

    def __repr__(self) -> str:
        # The connection string may carry a password anywhere in it: only its scheme is shown.
        shown = ", ".join(
            f"{f.name}={_redacted_url(self.url) if f.name == 'url' else getattr(self, f.name)!r}" for f in fields(self)
        )
        return f"MongoConfig({shown})"

    @classmethod
    def from_env(cls) -> MongoConfig:
        """The config from the shared variables of the environment
        (https://snodra.damoreira.com/docs/library-authors/configuration/#sql-and-mongodb-add-ons):
        ``SNODRA_STORE_MONGO_URI`` (required unless the store is given a client), ``SNODRA_STORE_MONGO_DATABASE``
        (optional when the URI names a database, and set it wins; required when the URI names none) and the positive
        retentions ``SNODRA_OUTBOX_RETENTION_MS``, ``SNODRA_IDEMPOTENCY_RETENTION_MS``,
        ``SNODRA_EXTERNAL_CALLS_RETENTION_MS``, ``SNODRA_SAGAS_ENDED_RETENTION_MS``,
        ``SNODRA_SAGAS_DISPATCH_RETENTION_MS``, ``SNODRA_SAGAS_FAILED_RETENTION_MS`` and
        ``SNODRA_DEADLINES_RETENTION_MS``, each also in its unit form (``SNODRA_OUTBOX_RETENTION=7d``), never both. A
        blank variable is unset; a value that does not read raises :class:`snodra.ConfigurationError` naming the
        variable."""
        environ = os.environ
        retentions: dict[str, Any] = {}
        for name, variable in RETENTION_VARIABLES:
            if (d := env.read_duration(environ, variable)) is not None:
                if d.seconds <= 0:
                    raise ConfigurationError(f"{d.variable} must be positive, got {d.text}")
                if math.floor(d.seconds) > MAX_TTL_SECONDS:
                    raise ConfigurationError(
                        f"the MongoDB message store needs a {name} ({d.variable}) of at most "
                        f"{duration_text_ms(MAX_TTL_SECONDS * 1000)} (a TTL index's bound), has {d.text}"
                    )
                retentions[name] = d.seconds
        url = env.value(environ, "SNODRA_STORE_MONGO_URI") or ""
        database = env.value(environ, "SNODRA_STORE_MONGO_DATABASE") or _database_of(url)
        return cls(url=url, database=database, **retentions)


RETENTION_VARIABLES: Final = (
    ("outbox_retention", "SNODRA_OUTBOX_RETENTION_MS"),
    ("idempotency_retention", "SNODRA_IDEMPOTENCY_RETENTION_MS"),
    ("external_calls_retention", "SNODRA_EXTERNAL_CALLS_RETENTION_MS"),
    ("sagas_ended_retention", "SNODRA_SAGAS_ENDED_RETENTION_MS"),
    ("sagas_dispatch_retention", "SNODRA_SAGAS_DISPATCH_RETENTION_MS"),
    ("sagas_failed_retention", "SNODRA_SAGAS_FAILED_RETENTION_MS"),
    ("deadlines_retention", "SNODRA_DEADLINES_RETENTION_MS"),
)
"""The retention fields of :class:`MongoConfig` and the variables :meth:`MongoConfig.from_env` reads them from."""


def _database_of(url: str) -> str:
    """The database a MongoDB connection string names (the path after the hosts, before the options), or ``""``. Read
    from the text alone: a ``mongodb+srv://`` string is never resolved here."""
    _, separator, rest = url.partition("://")
    if not separator:
        return ""
    _, slash, path = rest.partition("/")
    if not slash:
        return ""
    return unquote(path.partition("?")[0]).strip()


def _redacted_url(url: str) -> str:
    """What a printed config shows of a connection string: ``scheme://<hidden>`` when it starts with a plain scheme,
    else ``<hidden>`` (empty stays empty). Nothing past the scheme is parsed, so no shape of it can leak a password."""
    if not url:
        return ""
    match = _SCHEME.match(url)
    return f"{match.group(1)}://<hidden>" if match else "<hidden>"


_SCHEME: Final = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*)://")


@dataclass(slots=True)
class _MongoTx:
    """One transaction: the session it runs on and whether the store began it."""

    store: MongoStore
    session: AsyncClientSession
    owned: bool = False
    ended: bool = False


class _MongoBoundScope(AbstractAsyncContextManager[Tx]):
    """Binds a service's own session, already in a transaction, to the current context; ends nothing."""

    def __init__(self, store: MongoStore, session: AsyncClientSession) -> None:
        self._store = store
        self._session = session
        self._token: Token[Tx | None] | None = None
        self._joined = False

    async def __aenter__(self) -> Tx:
        if getattr(self._session, "client", self._store._client) is not self._store._client:
            raise MessageStoreFailed(
                "the MongoDB message store was given another message store's session; bind a session of its client"
            )
        current = current_transaction()
        if (
            current is not None
            and isinstance(current.inner, _MongoTx)
            and current.inner.store is self._store
            and current.inner.session is self._session
            and not current.inner.ended
        ):
            self._joined = True
            return current
        tx = Tx(_MongoTx(self._store, self._session, owned=False))
        self._token = bind_transaction(tx)
        return tx

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        if self._joined:
            return
        token, self._token = self._token, None
        if token is not None:
            unbind_transaction(token)


class _MongoTransactionScope(AbstractAsyncContextManager[Tx]):
    """The core's transaction context manager over a MongoDB session, refusing a transaction bound by another store."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store
        self._tx: Tx | None = None
        self._token: Token[Tx | None] | None = None
        self._joined = False

    async def __aenter__(self) -> Tx:
        current = current_transaction()
        if current is not None and self._store._inner(current) is not None:
            self._joined = True
            return current
        tx = await self._store.begin()
        self._tx = tx
        self._token = bind_transaction(tx)
        return tx

    async def __aexit__(self, exc_type: object, exc: object, traceback: object) -> None:
        if self._joined:
            return
        tx, self._tx = self._tx, None
        if tx is None:
            return
        try:
            if exc_type is None:
                await self._store.commit(tx)
            else:
                await self._store.rollback(tx)
        finally:
            token, self._token = self._token, None
            if token is not None:
                unbind_transaction(token)


class MongoStore:
    """The MongoDB message store: see the module docstring.

    ``client`` is a PyMongo async client the service already owns and configures; the store does not close it. Without
    one the store creates its own client from ``config.url`` and closes it. ``clock`` is the application's clock in
    epoch milliseconds (the wall clock by default), for tests that need known times; :meth:`use_clock` replaces it.
    """

    def __init__(
        self,
        config: MongoConfig | None = None,
        *,
        client: AsyncMongoClient[Any] | None = None,
        clock: Callable[[], int] | None = None,
    ) -> None:
        self._config = MongoConfig.from_env() if config is None else config
        if client is None and not self._config.url:
            raise ConfigurationError(
                "the MongoDB message store needs a connection string (MongoConfig.url, SNODRA_STORE_MONGO_URI) "
                "unless it is given a client"
            )
        self._client: AsyncMongoClient[Any] = AsyncMongoClient(self._config.url) if client is None else client
        self._owns_client = client is None
        self._database: AsyncDatabase[Any] = self._client[self._config.database]
        self._clock: Callable[[], int] = now_ms if clock is None else clock
        self._closed = False
        self._outbox_collection: AsyncCollection[Any] = self._database[OUTBOX_COLLECTION]
        self._processed_collection: AsyncCollection[Any] = self._database[PROCESSED_COLLECTION]
        self.outbox: OutboxStore = _MongoOutbox(self)
        self.processed: ProcessedStore = _MongoProcessed(self)
        self.dead_letters: DeadLetterStore = _MongoDeadLetters(self)
        self.control: ProcessorControlStore = _MongoControl(self)
        self.external: ExternalCallStore = _MongoExternalCalls(self)
        self.sagas: SagaStores = SagaStores(
            sagas=_MongoSagas(self),
            dispatch=_MongoDispatch(self),
            deadlines=_MongoDeadlines(self),
            failures=_MongoFailures(self),
            markers=_MongoMarkers(self),
        )

    @property
    def name(self) -> str:
        """The add-on's name: ``mongo``."""
        return NAME

    @property
    def config(self) -> MongoConfig:
        """The config the store was built with."""
        return self._config

    @property
    def client(self) -> AsyncMongoClient[Any]:
        """The PyMongo async client the store runs on: the service's own, or the one it created."""
        return self._client

    @property
    def database(self) -> AsyncDatabase[Any]:
        """The service's database, which holds the shared collections."""
        return self._database

    def use_clock(self, clock: Callable[[], int] | None) -> None:
        """The application's clock, epoch milliseconds: what the store stamps its own times with."""
        self._clock = now_ms if clock is None else clock

    def retentions(self) -> StoreRetentions:
        """The retentions that guard leases of the core (``RetentionReporter``): the application refuses one not
        longer than its lease."""
        return StoreRetentions(
            external_calls=self._config.external_calls_retention,
            sagas_dispatch=self._config.sagas_dispatch_retention,
        )

    async def close(self) -> None:
        """Closes a client the store created; a client the service owns stays open. Idempotent."""
        if self._closed:
            return
        self._closed = True
        if self._owns_client:
            with suppress(Exception):
                await self._client.close()

    # ---- transactions -------------------------------------------------------------------------

    def transaction(self, session: AsyncClientSession | None = None) -> AbstractAsyncContextManager[Tx]:
        """A transaction bound to the current context, or a new one.

        Without ``session`` this is the core's transaction context manager: it joins a transaction already bound (or
        refuses one bound by another message store), begins one of its own otherwise, and commits or rolls it back.
        With ``session`` it binds a session the service already runs a transaction on: the store writes on that
        session and never starts, commits or aborts anything on it.
        """
        if session is None:
            return _MongoTransactionScope(self)
        return _MongoBoundScope(self, session)

    def plain(self) -> Tx:
        """No transaction: what reads and writes outside one use."""
        return Tx.none()

    def session(self, tx: Tx | None = None) -> AsyncClientSession:
        """The session of ``tx`` (or of the bound transaction), for the service's own writes in its transaction.

        Raises :class:`snodra.MessageStoreFailed` when there is no live MongoDB transaction there.
        """
        chosen = current_transaction() if tx is None else tx
        if (
            chosen is None
            or not isinstance(chosen.inner, _MongoTx)
            or chosen.inner.store is not self
            or chosen.inner.ended
        ):
            raise MessageStoreFailed(
                "the MongoDB message store has no live session in that transaction: it is none, another message "
                "store's, or has ended"
            )
        return chosen.inner.session

    async def begin(self) -> Tx:
        """A transaction of the store's own, on a client session."""
        session: AsyncClientSession | None = None
        try:
            session = self._client.start_session()
            await session.start_transaction()
        except BaseException as error:
            if session is not None:
                with suppress(Exception):
                    await session.end_session()
            if isinstance(error, asyncio.CancelledError):
                raise
            raise _failure(error) from error
        return Tx(_MongoTx(self, session, owned=True))

    async def commit(self, tx: Tx) -> None:
        """Commits what ``tx`` wrote; a session the service owns is left alone."""
        inner = self._inner(tx)
        if inner is None or not inner.owned or inner.ended:
            return
        inner.ended = True
        try:
            await inner.session.commit_transaction()
        except Exception as error:
            raise _failure(error) from error
        finally:
            with suppress(Exception):
                await inner.session.end_session()

    async def rollback(self, tx: Tx) -> None:
        """Abandons ``tx``'s writes; never fails."""
        inner = self._inner(tx)
        if inner is None or not inner.owned or inner.ended:
            return
        inner.ended = True
        try:
            await inner.session.abort_transaction()
        except Exception:
            pass
        finally:
            with suppress(Exception):
                await inner.session.end_session()

    def _inner(self, tx: Tx | None) -> _MongoTx | None:
        """This store's live transaction in ``tx`` (or the bound one when ``tx`` is None); None outside one."""
        chosen = current_transaction() if tx is None else tx
        if chosen is None or chosen.inner is None:
            return None
        inner = chosen.inner
        if not isinstance(inner, _MongoTx) or inner.store is not self:
            raise MessageStoreFailed("the MongoDB message store was given another message store's transaction")
        return None if inner.ended else inner

    def _session(self, tx: Tx | None) -> AsyncClientSession | None:
        """The session an append or a marker joins, or None for a write that commits on its own."""
        inner = self._inner(tx)
        return None if inner is None else inner.session

    def _now(self) -> int:
        return int(self._clock())

    # ---- lifecycle ----------------------------------------------------------------------------

    async def init_schema(self) -> None:
        """Creates every index and TTL index of the layout, idempotently.

        Creating them creates the collections a transaction writes to before the first transaction does. An index that
        exists is left as it is and its options are not changed, so every instance sharing a database needs the same
        retentions.
        """
        for collection, indexes in self._layout():
            models = [_index_model(index) for index in indexes]
            try:
                await self._database[collection].create_indexes(models)
            except Exception as error:
                raise _failure(error) from error

    async def check_schema(self) -> None:
        """Fails unless the database has every collection and index of the layout, with the same keys, TTLs,
        uniqueness and partial filter; it creates nothing.
        """
        for collection, indexes in self._layout():
            if collection not in await self._database.list_collection_names():
                raise MessageStoreFailed(
                    f"the MongoDB message store's schema has no {collection!r} collection: call init_schema(), or "
                    "prepare the layout's indexes yourself"
                )
            try:
                present = await self._database[collection].index_information()
            except Exception as error:
                raise _failure(error) from error
            for index in indexes:
                actual = present.get(index.name)
                if actual is None:
                    raise MessageStoreFailed(
                        f"the MongoDB message store's schema has no {index.name!r} index on {collection!r}: call "
                        "init_schema(), or prepare the layout's indexes yourself"
                    )
                keys = tuple((str(name), int(direction)) for name, direction in actual.get("key", ()))
                if keys != index.keys:
                    raise MessageStoreFailed(
                        f"the MongoDB message store's index {index.name!r} on {collection!r} has the keys {keys}, "
                        f"not {index.keys}: drop it and call init_schema()"
                    )
                _check_index_options(collection, index, actual)

    async def background(self) -> None:
        """Runs nothing: MongoDB's TTL monitor deletes expired documents on the server, so the store has no purge of
        its own. It returns at once."""
        return

    def _layout(self) -> tuple[tuple[str, tuple[_Index, ...]], ...]:
        """Every collection and index :meth:`init_schema` creates, with the retentions of the config."""
        config = self._config
        return (
            (
                OUTBOX_COLLECTION,
                (
                    _Index("sentAt_1_createdAt_1_seq_1", (("sentAt", 1), ("createdAt", 1), ("seq", 1))),
                    _Index(
                        "sentAt_ttl",
                        (("sentAt", 1),),
                        ttl=_ttl_seconds(config.outbox_retention),
                        retention="SNODRA_OUTBOX_RETENTION_MS",
                    ),
                ),
            ),
            (
                PROCESSED_COLLECTION,
                (
                    _Index(
                        "processedAt_ttl",
                        (("processedAt", 1),),
                        ttl=_ttl_seconds(config.idempotency_retention),
                        retention="SNODRA_IDEMPOTENCY_RETENTION_MS",
                    ),
                ),
            ),
            (
                EXTERNAL_COLLECTION,
                (
                    _Index(
                        "updatedAt_ttl",
                        (("updatedAt", 1),),
                        ttl=_ttl_seconds(config.external_calls_retention),
                        retention="SNODRA_EXTERNAL_CALLS_RETENTION_MS",
                    ),
                ),
            ),
            (
                DEAD_LETTERS_COLLECTION,
                (
                    _Index(
                        "dead_letters_processor_key_offset",
                        (("processor", 1), ("key", 1), ("offset", 1)),
                    ),
                    _Index(
                        "dead_letters_processor_parked",
                        (("processor", 1), ("parkedAt", 1)),
                    ),
                    _Index("dead_letters_expire", (("expireAt", 1),), ttl=0),
                ),
            ),
            (
                SAGAS_COLLECTION,
                (
                    _Index(
                        "type_associations_live",
                        (("type", 1), ("associations.k", 1), ("associations.v", 1)),
                        partial={"ended": False},
                    ),
                    _Index(
                        "startKey_live_unique",
                        (("startKey", 1),),
                        unique=True,
                        partial={"ended": False, "startKey": {"$exists": True}},
                    ),
                    _Index(
                        "endedAt_ttl",
                        (("endedAt", 1),),
                        ttl=_ttl_seconds(config.sagas_ended_retention),
                        retention="SNODRA_SAGAS_ENDED_RETENTION_MS",
                    ),
                ),
            ),
            (
                SAGA_DISPATCH_COLLECTION,
                (
                    _Index("sagaId_1_seq_1", (("sagaId", 1), ("seq", 1))),
                    _Index(
                        "dispatchedAt_1_failedAt_1_sagaId_1_seq_1",
                        (("dispatchedAt", 1), ("failedAt", 1), ("sagaId", 1), ("seq", 1)),
                    ),
                    _Index(
                        "dispatchedAt_ttl",
                        (("dispatchedAt", 1),),
                        ttl=_ttl_seconds(config.sagas_dispatch_retention),
                        retention="SNODRA_SAGAS_DISPATCH_RETENTION_MS",
                    ),
                    _Index(
                        "failedAt_ttl",
                        (("failedAt", 1),),
                        ttl=_ttl_seconds(config.sagas_failed_retention),
                        retention="SNODRA_SAGAS_FAILED_RETENTION_MS",
                    ),
                    _Index(
                        "noticePending_noticeNextAt",
                        (("noticeNextAt", 1),),
                        partial={"noticePending": True},
                    ),
                ),
            ),
            (
                SAGA_LEASES_COLLECTION,
                (_Index("until_ttl", (("until", 1),), ttl=0),),
            ),
            (
                DEADLINES_COLLECTION,
                (
                    _Index("status_1_dueAt_1", (("status", 1), ("dueAt", 1))),
                    _Index("sagaId_1_status_1", (("sagaId", 1), ("status", 1))),
                    _Index(
                        "finishedAt_ttl",
                        (("finishedAt", 1),),
                        ttl=_ttl_seconds(config.deadlines_retention),
                        retention="SNODRA_DEADLINES_RETENTION_MS",
                    ),
                ),
            ),
            (
                SAGA_FAILURES_COLLECTION,
                (
                    _Index("sagaType_1_lastFailedAt_1", (("sagaType", 1), ("lastFailedAt", 1))),
                    _Index(
                        "lastFailedAt_ttl",
                        (("lastFailedAt", 1),),
                        ttl=_ttl_seconds(config.sagas_failed_retention),
                        retention="SNODRA_SAGAS_FAILED_RETENTION_MS",
                    ),
                ),
            ),
        )


@dataclass(frozen=True, slots=True)
class _Index:
    """One index of the layout: its name, ascending keys and options; for a retention TTL, the setting's name."""

    name: str
    keys: tuple[tuple[str, int], ...]
    ttl: int | None = None
    unique: bool = False
    partial: Mapping[str, object] | None = None
    retention: str | None = None


def _ttl_seconds(retention: float) -> int:
    """``retention`` in whole seconds, floored as the published retentions are stored: a positive sub-second retention
    becomes zero, and MongoDB's TTL monitor may then expire the document at once."""
    if retention <= 0:
        return 0
    return min(math.floor(retention), MAX_TTL_SECONDS)


def _index_model(index: _Index) -> IndexModel:
    options: dict[str, object] = {"name": index.name}
    if index.ttl is not None:
        options["expireAfterSeconds"] = index.ttl
    if index.unique:
        options["unique"] = True
    if index.partial is not None:
        options["partialFilterExpression"] = dict(index.partial)
    return IndexModel(list(index.keys), **options)


def _check_index_options(collection: str, index: _Index, actual: Mapping[str, Any]) -> None:
    """Fails unless one listed index carries the layout's TTL, uniqueness and partial filter."""
    where = f"the MongoDB message store's index {index.name!r} on {collection!r}"
    present_ttl = actual.get("expireAfterSeconds")
    if index.ttl is None and present_ttl is not None:
        raise MessageStoreFailed(f"{where} has a TTL, not none: drop it and call init_schema()")
    if index.ttl is not None and (present_ttl is None or int(present_ttl) != index.ttl):
        wanted = f"{duration_text_ms(index.ttl * 1000)} (expireAfterSeconds {index.ttl})"
        if index.retention is not None:
            if present_ttl is None:
                raise MessageStoreFailed(
                    f"{where} has no TTL, not {wanted}, set by {index.retention}: every instance sharing a database "
                    "needs the same retentions (drop the index and call init_schema())"
                )
            raise MessageStoreFailed(
                f"{where} has the TTL {duration_text_ms(int(present_ttl) * 1000)} (expireAfterSeconds "
                f"{present_ttl}), not {wanted}, set by {index.retention}: every instance sharing a database needs the "
                "same retentions"
            )
        present = (
            "no TTL"
            if present_ttl is None
            else f"the TTL {duration_text_ms(int(present_ttl) * 1000)} (expireAfterSeconds {present_ttl})"
        )
        raise MessageStoreFailed(
            f"{where} has {present}, not {wanted}: every instance sharing a database needs the same retentions"
        )
    if bool(actual.get("unique", False)) != index.unique:
        raise MessageStoreFailed(
            f"{where} is unique={bool(actual.get('unique', False))}, not {index.unique}: drop it and call init_schema()"
        )
    present_partial = actual.get("partialFilterExpression") or {}
    if _normalized(present_partial) != _normalized(index.partial or {}):
        raise MessageStoreFailed(
            f"{where} filters {present_partial}, not {dict(index.partial or {})}: drop it and call init_schema()"
        )


def _normalized(value: object) -> object:
    """A partial filter without its fields' order, which carries no meaning in MongoDB; an array keeps its order."""
    if isinstance(value, Mapping):
        return tuple(sorted((str(name), _normalized(child)) for name, child in value.items()))
    if isinstance(value, list | tuple):
        return tuple(_normalized(child) for child in value)
    return value


# ---- the outbox -----------------------------------------------------------------------------------


class _MongoOutbox:
    """The outbox on ``outbox``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    async def append(self, entry: OutboxEntry, *, tx: Tx | None = None) -> None:
        await self._insert(entry, self._store._session(tx))

    async def append_now(self, entry: OutboxEntry) -> None:
        await self._insert(entry, None)

    async def _insert(self, entry: OutboxEntry, session: AsyncClientSession | None) -> None:
        document = _outbox_document(entry)
        try:
            await self._store._outbox_collection.insert_one(document, session=session)
        except Exception as error:
            raise _failure(error) from error

    async def claim(self, owner: str, lease: float, limit: int) -> list[OutboxEntry]:
        if not owner:
            raise InvalidMessage("the MongoDB message store needs a non-empty claim owner")
        if limit <= 0:
            return []
        store = self._store
        collection = store._outbox_collection
        won: list[dict[str, Any]] = []
        won_ids: list[str] = []
        while len(won) < limit:
            now = store._now()
            query: dict[str, Any] = _unfinished()
            query["$or"] = _claimable(owner, now)
            if won_ids:
                query["_id"] = {"$nin": won_ids}
            try:
                candidates = await collection.find(
                    query,
                    sort=[("createdAt", 1), ("seq", 1), ("_id", 1)],
                    limit=limit - len(won),
                ).to_list(length=limit - len(won))
            except Exception as error:
                raise _failure(error) from error
            if not candidates:
                break
            for candidate in candidates:
                now = store._now()
                claimed = await self._take(candidate, owner, lease, now)
                if claimed is not None:
                    won.append(claimed)
                    won_ids.append(str(claimed["_id"]))
                    if len(won) >= limit:
                        break
        won.sort(key=lambda document: (document["createdAt"], int(document.get("seq", 0)), str(document["_id"])))
        return [_entry_from_document(document) for document in won]

    async def _take(
        self,
        candidate: Mapping[str, Any],
        owner: str,
        lease: float,
        now: int,
    ) -> dict[str, Any] | None:
        """Wins one candidate if it is still pending and claimable at ``now``; None when another relay won it."""
        query: dict[str, Any] = {**_unfinished(), "_id": candidate["_id"], "$or": _claimable(owner, now)}
        update = {"$set": {"owner": owner, "leaseUntil": _datetime(now + _milliseconds(lease))}}
        try:
            claimed = await self._store._outbox_collection.find_one_and_update(
                query,
                update,
                return_document=ReturnDocument.AFTER,
            )
        except Exception as error:
            raise _failure(error) from error
        return None if claimed is None else dict(claimed)

    async def mark_sent(self, ids: Sequence[str]) -> None:
        if not ids:
            return
        try:
            await self._store._outbox_collection.update_many(
                {"_id": {"$in": list(ids)}},
                {"$set": {"sentAt": _datetime(self._store._now())}},
            )
        except Exception as error:
            raise _failure(error) from error

    async def mark_attempt_failed(self, entry_id: str, error: str) -> None:
        try:
            await self._store._outbox_collection.update_one(
                {"_id": entry_id},
                {"$inc": {"attempts": 1}},
            )
        except Exception as cause:
            raise _failure(cause) from cause

    async def mark_failed(self, entry_id: str, error: str) -> None:
        try:
            await self._store._outbox_collection.update_one(
                {"_id": entry_id},
                {"$inc": {"attempts": 1}, "$set": {"failedAt": _datetime(self._store._now())}},
            )
        except Exception as cause:
            raise _failure(cause) from cause

    async def purge(self, sent_before_ms: int) -> int:
        try:
            result = await self._store._outbox_collection.delete_many({"sentAt": {"$lt": _datetime(sent_before_ms)}})
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count)

    async def pending(self) -> int:
        try:
            return int(await self._store._outbox_collection.count_documents(_unfinished()))
        except Exception as error:
            raise _failure(error) from error

    def on_append(self, wake: Callable[[], None]) -> AppendListener:
        """Registers nothing: the MongoDB store has no notification the relay could wait on, so it polls."""
        return AppendListener(lambda: None)

    async def oldest_pending(self) -> int | None:
        try:
            document = await self._store._outbox_collection.find_one(
                _unfinished(),
                sort=[("createdAt", 1), ("seq", 1)],
                projection={"createdAt": 1},
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _ms_value(document.get("createdAt"))


def _unfinished() -> dict[str, Any]:
    """Neither sent nor given up on (a missing field is null)."""
    return {"sentAt": None, "failedAt": None}


def _claimable(owner: str, now: int) -> list[dict[str, Any]]:
    """Nobody holds it, ``owner`` does, or its holder's lease has passed at ``now``."""
    return [
        {"owner": None},
        {"owner": owner},
        {"leaseUntil": {"$lte": _datetime(now)}},
    ]


def _outbox_document(entry: OutboxEntry) -> dict[str, Any]:
    """The layout's outbox document for ``entry``.

    ``key``, ``sentAt`` and ``failedAt`` are written as null when they have no value; ``owner`` and ``leaseUntil`` are
    absent until a relay claims the entry, and no ``_class`` is written.
    """
    check_outbox_payload(entry.type_name, entry.payload)
    headers = _headers(entry.headers)
    payload = json.loads(entry.payload)
    attempts = int(entry.attempts)
    if not -(2**31) <= attempts <= 2**31 - 1:
        raise InvalidMessage("an outbox entry's attempts must fit a signed 32-bit integer")
    return {
        "_id": entry.id,
        "type": entry.type_name,
        "key": entry.key,
        "headers": headers,
        "payload": payload,
        "createdAt": _datetime(entry.created_at_ms),
        "seq": Int64(entry.seq),
        "attempts": attempts,
        "sentAt": None,
        "failedAt": None,
    }


def _headers(headers: Mapping[str, str]) -> dict[str, str]:
    """The headers as the layout stores them: an object whose values are all strings."""
    stored: dict[str, str] = {}
    for name, value in (headers or {}).items():
        if not isinstance(name, str) or not isinstance(value, str):
            raise InvalidMessage("an outbox entry's headers must be a map of strings")
        if _has_surrogate(name) or _has_surrogate(value):
            raise InvalidMessage("an outbox entry's headers hold a lone surrogate, which a document cannot keep")
        stored[name] = value
    return stored


def _has_surrogate(text: str) -> bool:
    return any(0xD800 <= ord(char) <= 0xDFFF for char in text)


def _entry_from_document(document: Mapping[str, Any]) -> OutboxEntry:
    """One outbox document as the core's entry; a missing optional field is none."""
    key = document.get("key")
    created = document.get("createdAt")
    if created is None:
        raise MessageStoreFailed("the MongoDB message store cannot read an outbox entry without its createdAt")
    payload = document.get("payload")
    if payload is None:
        payload = {}
    if not isinstance(payload, Mapping):
        raise MessageStoreFailed("the MongoDB message store cannot read an outbox payload that is not a document")
    try:
        text = json.dumps(_plain(payload), ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as error:
        raise MessageStoreFailed(f"the MongoDB message store cannot read an outbox payload: {error}") from error
    return OutboxEntry(
        id=str(document["_id"]),
        type_name=str(document.get("type", "")),
        key=None if key is None else str(key),
        headers=_read_headers(document.get("headers")),
        payload=text.encode(),
        created_at_ms=_ms_value(created),
        seq=int(document.get("seq", 0)),
        attempts=int(document.get("attempts", 0)),
    )


def _read_headers(value: object) -> dict[str, str]:
    """A stored headers object; a missing one is empty, and a non-string value reads as its JSON text."""
    if value is None:
        return {}
    if not isinstance(value, Mapping):
        raise MessageStoreFailed("the MongoDB message store cannot read headers that are not a document")
    headers: dict[str, str] = {}
    for name, child in value.items():
        if isinstance(child, str):
            headers[str(name)] = child
        else:
            headers[str(name)] = json.dumps(_plain(child), ensure_ascii=False, separators=(",", ":"))
    return headers


def _plain(value: object) -> object:
    """A BSON value as the JSON value it was written from: int32 and int64 become ints, documents and arrays recurse."""
    if isinstance(value, Int64):
        return int(value)
    if isinstance(value, Mapping):
        return {str(name): _plain(child) for name, child in value.items()}
    if isinstance(value, list | tuple):
        return [_plain(child) for child in value]
    return value


# ---- the processed events -------------------------------------------------------------------------


class _MongoProcessed:
    """The processed-event markers on ``processed_events``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    async def record(self, marker: ProcessedMarker, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            await self._store._processed_collection.insert_one(_marker_document(marker), session=session)
        except DuplicateKeyError:
            return False
        except Exception as error:
            raise _failure(error) from error
        return True

    async def exists(self, marker_id: str) -> bool:
        try:
            document = await self._store._processed_collection.find_one(
                {"_id": marker_id},
                projection={"_id": 1},
            )
        except Exception as error:
            raise _failure(error) from error
        return document is not None

    async def delete_markers(self, processor: str, ranges: Sequence[ReplayRange]) -> int:
        deleted = 0
        for replay in ranges:
            query = {
                "processor": processor,
                "topic": replay.source,
                "partition": _segment_value(replay.segment),
                "offset": {"$gte": _position_value(replay.start), "$lt": _position_value(replay.until)},
            }
            try:
                result = await self._store._processed_collection.delete_many(query)
            except Exception as error:
                raise _failure(error) from error
            deleted += int(result.deleted_count)
        return deleted

    async def purge(self, before_ms: int) -> int:
        try:
            result = await self._store._processed_collection.delete_many({"processedAt": {"$lt": _datetime(before_ms)}})
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count)


def _marker_document(marker: ProcessedMarker) -> dict[str, Any]:
    """The layout's marker: the four position fields only when the marker carries them."""
    document: dict[str, Any] = {
        "_id": marker.id,
        "type": marker.type_name,
        "processedAt": _datetime(marker.processed_at_ms),
    }
    if marker.processor is not None:
        document["processor"] = marker.processor
    if marker.source is not None:
        document["topic"] = marker.source
    if marker.segment is not None:
        document["partition"] = _segment_value(marker.segment)
    if marker.position is not None:
        document["offset"] = _position_value(marker.position)
    return document


def _segment_value(segment: str) -> int | str:
    """A segment as stored: an int32 when it is a canonical decimal one, else the string."""
    try:
        number = int(segment, 10)
    except (TypeError, ValueError):
        return str(segment)
    if str(number) == segment and -(2**31) <= number <= 2**31 - 1:
        return number
    return str(segment)


def _position_value(position: str) -> Int64 | str:
    """A position as stored: an int64 when it is a canonical decimal one, else the string."""
    try:
        number = int(position, 10)
    except (TypeError, ValueError):
        return str(position)
    if str(number) == position and -(2**63) <= number <= 2**63 - 1:
        return Int64(number)
    return str(position)


# ---- the dead letters -----------------------------------------------------------------------------


class _MongoDeadLetters:
    """The dead letters on ``dead_letters``. Every write but :meth:`delete_in` commits on its own, outside the
    transaction bound to the context; MongoDB's TTL monitor removes an expired letter, as the layout documents."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[DEAD_LETTERS_COLLECTION]

    def _live(self) -> dict[str, Any]:
        """A letter whose expireAt is at or before now is gone (MongoDB's TTL monitor may not have removed it yet)."""
        return {"expireAt": {"$gt": _datetime(self._store._now())}}

    async def park(self, letter: DeadLetter) -> Parked:
        now = _datetime(self._store._now())
        try:
            # An expired letter of the same id is gone: its id is free again.
            await self._collection.delete_one({"_id": letter.id, "expireAt": {"$lte": now}})
            await self._collection.insert_one(_dead_letter_document(letter))
        except DuplicateKeyError:
            return Parked.ALREADY
        except Exception as error:
            raise _failure(error) from error
        return Parked.NEW

    async def head(self, processor: str, key: str) -> str | None:
        try:
            document = await self._collection.find_one(
                {
                    "processor": processor,
                    "key": key,
                    "reason": {"$ne": DeadLetterReason.INVALID.value},
                    **self._live(),
                },
                sort=[("offset", 1), ("_id", 1)],
                projection={"_id": 1},
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else str(document["_id"])

    async def earlier(self, processor: str, key: str, position: str) -> str | None:
        try:
            document = await self._collection.find_one(
                {
                    "processor": processor,
                    "key": key,
                    "reason": {"$ne": DeadLetterReason.INVALID.value},
                    "offset": {"$lt": _position_value(position)},
                    **self._live(),
                },
                sort=[("offset", 1), ("_id", 1)],
                projection={"_id": 1},
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else str(document["_id"])

    async def parked_keys(self, processor: str, source: str, segments: Sequence[str]) -> set[str]:
        if not segments:
            return set()
        query = {
            "processor": processor,
            "topic": source,
            "partition": {"$in": [_segment_value(segment) for segment in segments]},
            "reason": {"$ne": DeadLetterReason.INVALID.value},
            "key": {"$exists": True, "$ne": None},
            **self._live(),
        }
        try:
            documents = await self._collection.find(query, projection={"key": 1}).to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return {str(document["key"]) for document in documents if document.get("key") is not None}

    async def get(self, letter: str) -> DeadLetter | None:
        try:
            document = await self._collection.find_one({"_id": letter, **self._live()})
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _dead_letter_from_document(document)

    async def list(self, processor: str | None = None, limit: int | None = None) -> builtins.list[DeadLetter]:
        if limit is not None and int(limit) <= 0:
            return []
        query: dict[str, Any] = self._live()
        if processor is not None:
            query["processor"] = processor
        try:
            found = self._collection.find(query, sort=[("parkedAt", 1), ("_id", 1)])
            if limit is not None:
                found = found.limit(int(limit))
            documents = await found.to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return [_dead_letter_from_document(document) for document in documents]

    async def summaries(self, processor: str) -> builtins.list[DeadLetterSummary]:
        try:
            documents = await self._collection.find(
                {"processor": processor, **self._live()},
                projection={"key": 1, "offset": 1, "reason": 1, "parkedAt": 1},
                sort=[("offset", 1), ("_id", 1)],
            ).to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return [
            DeadLetterSummary(
                id=str(document["_id"]),
                key=None if document.get("key") is None else str(document["key"]),
                position=_stored_text(document.get("offset")),
                reason=DeadLetterReason(str(document["reason"])),
                parked_at_ms=_ms_value(document["parkedAt"]),
            )
            for document in documents
        ]

    async def count(self, processor: str | None = None) -> int:
        query: dict[str, Any] = self._live()
        if processor is not None:
            query["processor"] = processor
        try:
            return int(await self._collection.count_documents(query))
        except Exception as error:
            raise _failure(error) from error

    async def delete(self, letter: str) -> bool:
        try:
            result = await self._collection.delete_one({"_id": letter, **self._live()})
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count) > 0

    async def delete_in(self, letter: str, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            result = await self._collection.delete_one({"_id": letter, **self._live()}, session=session)
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count) > 0

    async def record_failure(self, letter: str, error: DeadLetterError, now_ms: int) -> bool:
        try:
            result = await self._collection.update_one(
                {"_id": letter, **self._live()},
                {
                    "$inc": {"attempts": 1},
                    "$set": {
                        "reason": DeadLetterReason.HANDLER_FAILED.value,
                        "error": {"type": error.type_name, "message": error.message},
                        "lastAttemptAt": _datetime(now_ms),
                    },
                    "$unset": {"blockedBy": ""},
                },
            )
        except Exception as cause:
            raise _failure(cause) from cause
        return int(result.matched_count) == 1


def _dead_letter_document(letter: DeadLetter) -> dict[str, Any]:
    """The layout's dead-letter document for ``letter``: optional fields absent, never null.

    A value that carries nothing is absent too: a blank ``eventId``, ``eventType`` or ``blockedBy`` is not written,
    and an empty payload has neither ``payload`` nor ``payloadBinary``. The published layout says a blank id or type
    is absent; Kotlin's writer stores a non-null empty string instead, so this store follows the layout and Go. A key
    is written whenever it is not ``None`` (an empty key is still a key).
    """
    payload = bytes(letter.payload)
    document: dict[str, Any] = {
        "_id": letter.id,
        "processor": letter.processor,
        "topic": letter.source,
        "partition": _segment_value(letter.segment),
        "offset": _position_value(letter.position),
        "headers": _headers(letter.headers),
        "reason": letter.reason.value,
        "error": {"type": letter.error.type_name, "message": letter.error.message},
        "attempts": int(letter.attempts),
        "parkedAt": _datetime(letter.parked_at_ms),
        "lastAttemptAt": _datetime(letter.last_attempt_at_ms),
        "expireAt": _datetime(letter.expire_at_ms),
    }
    if letter.key is not None:
        document["key"] = letter.key
    if letter.event_id:
        document["eventId"] = letter.event_id
    if letter.event_type:
        document["eventType"] = letter.event_type
    if letter.blocked_by:
        document["blockedBy"] = letter.blocked_by
    if payload:
        try:
            document["payload"] = payload.decode("utf-8")
        except UnicodeDecodeError:
            document["payloadBinary"] = payload
    if letter.replay:
        document["replay"] = True
    return document


def _dead_letter_from_document(document: Mapping[str, Any]) -> DeadLetter:
    """A dead-letter document as the core's letter; a missing optional field is none, and a missing
    ``lastAttemptAt`` reads as ``parkedAt``."""
    payload = document.get("payload")
    raw = str(payload).encode() if payload is not None else bytes(document.get("payloadBinary") or b"")
    parked_at = _ms_value(document["parkedAt"])
    last_attempt = document.get("lastAttemptAt")
    return DeadLetter(
        id=str(document["_id"]),
        processor=str(document["processor"]),
        source=str(document["topic"]),
        segment=_stored_text(document.get("partition")),
        position=_stored_text(document.get("offset")),
        key=None if document.get("key") is None else str(document["key"]),
        event_id=None if document.get("eventId") is None else str(document["eventId"]),
        event_type=None if document.get("eventType") is None else str(document["eventType"]),
        headers=_read_headers(document.get("headers")),
        payload=raw,
        reason=DeadLetterReason(str(document["reason"])),
        error=DeadLetterError(
            "" if (document.get("error") or {}).get("type") is None else str(document["error"]["type"]),
            "" if (document.get("error") or {}).get("message") is None else str(document["error"]["message"]),
        ),
        blocked_by=None if document.get("blockedBy") is None else str(document["blockedBy"]),
        attempts=int(document.get("attempts", 0)),
        parked_at_ms=parked_at,
        last_attempt_at_ms=parked_at if last_attempt is None else _ms_value(last_attempt),
        expire_at_ms=_ms_value(document["expireAt"]),
        replay=bool(document.get("replay", False)),
    )


# ---- the processor control ------------------------------------------------------------------------


class _MongoControl:
    """The processor control state on ``processor_control``: one document per processor, every field present. Every
    write commits on its own, outside any transaction."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[CONTROL_COLLECTION]

    async def get(self, processor: str) -> ProcessorControlState:
        try:
            document = await self._collection.find_one({"_id": processor})
        except Exception as error:
            raise _failure(error) from error
        return _control_state(processor, document)

    async def set_paused(self, processor: str, paused: bool, by: str, now_ms: int) -> None:
        update = {
            "$set": {
                "paused": paused,
                "pausedAt": _datetime(now_ms) if paused else None,
                "pausedBy": by if paused else None,
                "updatedAt": _datetime(now_ms),
            },
            "$setOnInsert": {"operation": None, "replay": []},
        }
        try:
            await self._collection.update_one({"_id": processor}, update, upsert=True)
        except Exception as error:
            raise _failure(error) from error

    async def lock(self, processor: str, operation: str, lease_until_ms: int, now_ms: int) -> Locked:
        renewed = await self._renew(processor, operation, lease_until_ms, now_ms)
        if renewed:
            return Locked.was_taken()
        taken = {
            "$set": {
                "operation": {
                    "id": operation,
                    "kind": RESET_KIND,
                    "leaseUntil": _datetime(lease_until_ms),
                    "preparedAt": _datetime(now_ms),
                },
                "updatedAt": _datetime(now_ms),
            },
            "$setOnInsert": {"paused": False, "pausedAt": None, "pausedBy": None, "replay": []},
        }
        free = {
            "_id": processor,
            "$or": [
                {"operation": None},
                {"operation.leaseUntil": {"$lte": _datetime(now_ms)}},
            ],
        }
        try:
            result = await self._collection.update_one(free, taken, upsert=True)
        except DuplicateKeyError:
            return await self._held_or_renewed(processor, operation, lease_until_ms, now_ms)
        except Exception as error:
            raise _failure(error) from error
        if int(result.matched_count) == 1 or result.upserted_id is not None:
            return Locked.was_taken()
        return await self._held_or_renewed(processor, operation, lease_until_ms, now_ms)

    async def _held_or_renewed(self, processor: str, operation: str, lease_until_ms: int, now_ms: int) -> Locked:
        """The lock when another instance prepared the same operation concurrently, else who holds it.

        This call's renewal ran before that prepare committed; the fresh read sees it. A prepare for the operation
        that holds the lock is a renewal, never a refusal.
        """
        state = await self.get(processor)
        if (
            state.operation is not None
            and state.operation.id == operation
            and await self._renew(processor, operation, lease_until_ms, now_ms)
        ):
            return Locked.was_taken()
        return Locked(False, state.operation)

    async def _renew(self, processor: str, operation: str, lease_until_ms: int, now_ms: int) -> bool:
        try:
            result = await self._collection.update_one(
                {"_id": processor, "operation.id": operation},
                {"$set": {"operation.leaseUntil": _datetime(lease_until_ms), "updatedAt": _datetime(now_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def extend(self, processor: str, operation: str, lease_until_ms: int, now_ms: int) -> bool:
        return await self._renew(processor, operation, lease_until_ms, now_ms)

    async def release(self, processor: str, operation: str, now_ms: int) -> bool:
        return await self._clear(processor, operation, now_ms, expired_only=False)

    async def expire(self, processor: str, operation: str, now_ms: int) -> bool:
        return await self._clear(processor, operation, now_ms, expired_only=True)

    async def _clear(self, processor: str, operation: str, now_ms: int, *, expired_only: bool) -> bool:
        query: dict[str, Any] = {"_id": processor, "operation.id": operation}
        if expired_only:
            query["operation.leaseUntil"] = {"$lte": _datetime(now_ms)}
        try:
            result = await self._collection.update_one(
                query,
                {"$set": {"operation": None, "updatedAt": _datetime(now_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def set_replay(self, processor: str, ranges: Sequence[ReplayRange], now_ms: int) -> None:
        update = {
            "$set": {
                "replay": [_replay_range_document(replay) for replay in ranges],
                "updatedAt": _datetime(now_ms),
            },
            "$setOnInsert": {"paused": False, "pausedAt": None, "pausedBy": None, "operation": None},
        }
        try:
            await self._collection.update_one({"_id": processor}, update, upsert=True)
        except Exception as error:
            raise _failure(error) from error

    async def remove_range(self, processor: str, replay_range: ReplayRange, now_ms: int) -> bool:
        document = _replay_range_document(replay_range)
        try:
            result = await self._collection.update_one(
                {"_id": processor, "replay": {"$elemMatch": document}},
                {"$pull": {"replay": document}, "$set": {"updatedAt": _datetime(now_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.modified_count) == 1


def _replay_range_document(replay: ReplayRange) -> dict[str, Any]:
    """A range as ``processor_control.replay`` keeps it: topic, partition, from and until, in that order."""
    return {
        "topic": replay.source,
        "partition": _segment_value(replay.segment),
        "from": _position_value(replay.start),
        "until": _position_value(replay.until),
    }


def _control_state(processor: str, document: Mapping[str, Any] | None) -> ProcessorControlState:
    if document is None:
        return ProcessorControlState(processor)
    operation: ControlOperation | None = None
    stored_operation = document.get("operation")
    if isinstance(stored_operation, Mapping):
        lease = stored_operation.get("leaseUntil")
        prepared = stored_operation.get("preparedAt")
        identifier = stored_operation.get("id")
        kind = stored_operation.get("kind")
        operation = ControlOperation(
            id="" if identifier is None else str(identifier),
            kind=RESET_KIND if kind is None else str(kind),
            lease_until_ms=0 if lease is None else _ms_value(lease),
            prepared_at_ms=0 if prepared is None else _ms_value(prepared),
        )
    replay: list[ReplayRange] = []
    for item in document.get("replay") or ():
        if not isinstance(item, Mapping):
            continue
        source = item.get("topic")
        if source is None:
            continue
        replay.append(
            ReplayRange(
                source=str(source),
                segment=_stored_text(item.get("partition")),
                start=_stored_text(item.get("from")),
                until=_stored_text(item.get("until")),
            )
        )
    paused_at = document.get("pausedAt")
    updated_at = document.get("updatedAt")
    return ProcessorControlState(
        processor=str(document.get("_id", processor)),
        paused=bool(document.get("paused", False)),
        paused_at_ms=None if paused_at is None else _ms_value(paused_at),
        paused_by=None if document.get("pausedBy") is None else str(document["pausedBy"]),
        operation=operation,
        replay=tuple(replay),
        updated_at_ms=None if updated_at is None else _ms_value(updated_at),
    )


def _stored_text(value: object) -> str:
    """A stored segment or position as text; an absent or unknown value reads as the empty one."""
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, int):
        return str(value)
    return str(value)


# ---- the external calls ---------------------------------------------------------------------------


class _MongoExternalCalls:
    """``external_calls``: every write is one document write of its own, outside any transaction; every write after the
    insert is conditional on the record read or owned."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[EXTERNAL_COLLECTION]

    async def insert(self, call: ExternalCall) -> bool:
        document: dict[str, Any] = {
            "_id": call.key,
            "status": call.status.value,
            "attempts": call.attempts,
            "updatedAt": _datetime(call.updated_at_ms),
        }
        if call.reply is not None:
            document["reply"] = call.reply
        if call.error is not None:
            document["error"] = call.error
        if call.lease_until_ms is not None:
            document["leaseUntil"] = _datetime(call.lease_until_ms)
        if call.owner is not None:
            document["owner"] = call.owner
        try:
            await self._collection.insert_one(document)
        except DuplicateKeyError:
            return False
        except Exception as error:
            raise _failure(error) from error
        return True

    async def find(self, key: str) -> ExternalCall | None:
        try:
            document = await self._collection.find_one({"_id": key})
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _external_from_document(document)

    async def take_over(self, seen: ExternalCall, owner: str, lease_until_ms: int, now_ms: int) -> ExternalCall | None:
        try:
            document = await self._collection.find_one_and_update(
                _external_as_read(seen),
                {
                    "$set": {
                        "leaseUntil": _datetime(lease_until_ms),
                        "updatedAt": _datetime(now_ms),
                        "owner": owner,
                    },
                    "$inc": {"attempts": 1},
                },
                return_document=ReturnDocument.AFTER,
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _external_from_document(document)

    async def expire(self, seen: ExternalCall, now_ms: int) -> bool:
        return await self._settle(seen, ExternalCallStatus.UNKNOWN, now_ms, reply=None, error=None)

    async def succeed(self, key: str, owner: str, reply: str, now_ms: int) -> bool:
        try:
            result = await self._collection.update_one(
                _external_owned(key, owner),
                {
                    "$set": {
                        "status": ExternalCallStatus.SUCCEEDED.value,
                        "reply": reply,
                        "updatedAt": _datetime(now_ms),
                    },
                    "$unset": {"error": "", "leaseUntil": "", "owner": ""},
                },
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def fail(self, key: str, owner: str, error: str, now_ms: int) -> bool:
        try:
            result = await self._collection.update_one(
                _external_owned(key, owner),
                {
                    "$set": {
                        "status": ExternalCallStatus.FAILED.value,
                        "error": error,
                        "updatedAt": _datetime(now_ms),
                    },
                    "$unset": {"leaseUntil": "", "owner": ""},
                },
            )
        except Exception as cause:
            raise _failure(cause) from cause
        return int(result.matched_count) == 1

    async def mark_unknown(self, key: str, owner: str, now_ms: int) -> bool:
        try:
            result = await self._collection.update_one(
                _external_owned(key, owner),
                {
                    "$set": {"status": ExternalCallStatus.UNKNOWN.value, "updatedAt": _datetime(now_ms)},
                    "$unset": {"leaseUntil": "", "owner": ""},
                },
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def reset(self, key: str, owner: str) -> bool:
        try:
            result = await self._collection.delete_one(_external_owned(key, owner))
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count) == 1

    async def _settle(
        self,
        seen: ExternalCall,
        status: ExternalCallStatus,
        now_ms: int,
        *,
        reply: str | None,
        error: str | None,
    ) -> bool:
        set_fields: dict[str, Any] = {"status": status.value, "updatedAt": _datetime(now_ms)}
        unset = {"leaseUntil": "", "owner": ""}
        if reply is not None:
            set_fields["reply"] = reply
        if error is not None:
            set_fields["error"] = error
        try:
            result = await self._collection.update_one(_external_as_read(seen), {"$set": set_fields, "$unset": unset})
        except Exception as cause:
            raise _failure(cause) from cause
        return int(result.matched_count) == 1


def _external_owned(key: str, owner: str) -> dict[str, Any]:
    return {"_id": key, "status": ExternalCallStatus.IN_PROGRESS.value, "owner": owner}


def _external_as_read(seen: ExternalCall) -> dict[str, Any]:
    return {
        "_id": seen.key,
        "status": ExternalCallStatus.IN_PROGRESS.value,
        "owner": seen.owner,
        "leaseUntil": None if seen.lease_until_ms is None else _datetime(seen.lease_until_ms),
    }


def _external_from_document(document: Mapping[str, Any]) -> ExternalCall:
    lease = document.get("leaseUntil")
    return ExternalCall(
        key=str(document["_id"]),
        status=ExternalCallStatus(str(document["status"])),
        reply=None if document.get("reply") is None else str(document["reply"]),
        error=None if document.get("error") is None else str(document["error"]),
        attempts=int(document.get("attempts", 0)),
        updated_at_ms=_ms_value(document["updatedAt"]),
        lease_until_ms=None if lease is None else _ms_value(lease),
        owner=None if document.get("owner") is None else str(document["owner"]),
    )


# ---- the sagas ------------------------------------------------------------------------------------


class _MongoSagas:
    """``sagas``: one document per instance, transactional with the caller's session."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[SAGAS_COLLECTION]

    async def find_by_id(self, saga_id: str, *, tx: Tx | None = None) -> SagaDocument | None:
        session = self._store._session(tx)
        try:
            document = await self._collection.find_one({"_id": saga_id}, session=session)
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _saga_from_document(document)

    async def find_live(self, type_name: str, key: str, value: str, *, tx: Tx | None = None) -> list[SagaDocument]:
        session = self._store._session(tx)
        query = {
            "type": type_name,
            "ended": False,
            "associations": {"$elemMatch": {"k": key, "v": value}},
        }
        try:
            documents = (
                await self._collection.find(query, session=session)
                .sort([("createdAt", 1), ("_id", 1)])
                .to_list(length=None)
            )
        except Exception as error:
            raise _failure(error) from error
        return [_saga_from_document(document) for document in documents]

    async def insert(self, saga: SagaDocument, *, tx: Tx | None = None) -> None:
        session = self._store._session(tx)
        try:
            await self._collection.insert_one(_saga_document(saga), session=session)
        except Exception as error:
            raise _failure(error) from error

    async def update(self, saga: SagaDocument, expected_version: int, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            result = await self._collection.replace_one(
                {"_id": saga.id, "version": Int64(expected_version)},
                _saga_document(saga),
                session=session,
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def count_live_by_type(self) -> dict[str, int]:
        try:
            cursor = await self._collection.aggregate(
                [
                    {"$match": {"ended": False}},
                    {"$group": {"_id": "$type", "n": {"$sum": 1}}},
                ]
            )
            documents = await cursor.to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return {str(document["_id"]): int(document["n"]) for document in documents}


def _saga_document(saga: SagaDocument) -> dict[str, Any]:
    document: dict[str, Any] = {
        "_id": saga.id,
        "type": saga.type_name,
        "state": saga.state,
        "associations": [{"k": association.key, "v": association.value} for association in saga.associations],
        "ended": saga.ended,
        "version": Int64(saga.version),
        "createdAt": _datetime(saga.created_at_ms),
        "updatedAt": _datetime(saga.updated_at_ms),
    }
    if saga.start_key is not None:
        document["startKey"] = saga.start_key
    if saga.ended_at_ms is not None:
        document["endedAt"] = _datetime(saga.ended_at_ms)
    return document


def _saga_from_document(document: Mapping[str, Any]) -> SagaDocument:
    associations = tuple(
        Association(str(item["k"]), str(item["v"]))
        for item in document.get("associations") or ()
        if isinstance(item, Mapping) and item.get("k") is not None and item.get("v") is not None
    )
    ended_at = document.get("endedAt")
    return SagaDocument(
        id=str(document["_id"]),
        type_name=str(document["type"]),
        state=str(document["state"]),
        associations=associations,
        start_key=None if document.get("startKey") is None else str(document["startKey"]),
        ended=bool(document.get("ended", False)),
        ended_at_ms=None if ended_at is None else _ms_value(ended_at),
        version=int(document.get("version", 0)),
        created_at_ms=_ms_value(document["createdAt"]),
        updated_at_ms=_ms_value(document["updatedAt"]),
    )


class _MongoDispatch:
    """``saga_dispatch`` and ``saga_dispatch_leases``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[SAGA_DISPATCH_COLLECTION]

    @property
    def _leases(self) -> AsyncCollection[Any]:
        return self._store.database[SAGA_LEASES_COLLECTION]

    async def record(self, entries: Sequence[SagaDispatchDocument], *, tx: Tx | None = None) -> None:
        for entry in entries:
            if entry.kind is DispatchKind.EVENT:
                check_outbox_payload(entry.type_name, entry.payload.encode())
        if not entries:
            return
        session = self._store._session(tx)
        try:
            await self._collection.insert_many([_dispatch_document(entry) for entry in entries], session=session)
        except Exception as error:
            raise _failure(error) from error

    async def due_sagas(self, now_ms: int, except_sagas: Sequence[str], limit: int) -> list[str]:
        if limit <= 0:
            return []
        match: dict[str, Any] = {"dispatchedAt": None, "failedAt": None}
        if except_sagas:
            match["sagaId"] = {"$nin": list(except_sagas)}
        pipeline: list[dict[str, Any]] = [
            {"$match": match},
            {"$sort": {"sagaId": 1, "seq": 1}},
            {"$group": {"_id": "$sagaId", "next": {"$first": "$nextAttemptAt"}, "since": {"$first": "$createdAt"}}},
            {"$match": {"$or": [{"next": None}, {"next": {"$lte": _datetime(now_ms)}}]}},
            {"$sort": {"since": 1, "_id": 1}},
            {"$limit": int(limit)},
        ]
        try:
            cursor = await self._collection.aggregate(pipeline)
            documents = await cursor.to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return [str(document["_id"]) for document in documents]

    async def next_pending(self, saga_id: str) -> SagaDispatchDocument | None:
        try:
            document = await self._collection.find_one(
                {"sagaId": saga_id, "dispatchedAt": None, "failedAt": None},
                sort=[("seq", 1)],
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _dispatch_from_document(document)

    async def mark_dispatched(self, entry_id: str, now_ms: int, *, tx: Tx | None = None) -> None:
        session = self._store._session(tx)
        try:
            await self._collection.update_one(
                {"_id": entry_id}, {"$set": {"dispatchedAt": _datetime(now_ms)}}, session=session
            )
        except Exception as error:
            raise _failure(error) from error

    async def schedule_retry(self, entry_id: str, attempts: int, next_attempt_at_ms: int) -> None:
        try:
            await self._collection.update_one(
                {"_id": entry_id},
                {"$set": {"attempts": attempts, "nextAttemptAt": _datetime(next_attempt_at_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error

    async def mark_failed(self, entry_id: str, failure: DispatchFailure) -> None:
        set_fields: dict[str, Any] = {
            "failedAt": _datetime(failure.failed_at_ms),
            "failureReason": failure.reason.value,
            "failureMessage": failure.message,
        }
        if failure.attempts is not None:
            set_fields["attempts"] = failure.attempts
        update: dict[str, Any] = {"$set": set_fields}
        if failure.notice_at_ms is None:
            update["$unset"] = {"noticePending": "", "noticeAttempts": "", "noticeNextAt": ""}
        else:
            set_fields.update(
                {
                    "noticePending": True,
                    "noticeAttempts": 0,
                    "noticeNextAt": _datetime(failure.notice_at_ms),
                }
            )
        try:
            await self._collection.update_one({"_id": entry_id}, update)
        except Exception as error:
            raise _failure(error) from error

    async def claim_due_notice(self, now_ms: int, reserve_until_ms: int) -> SagaDispatchDocument | None:
        query = {
            "noticePending": True,
            "$or": [
                {"noticeNextAt": None},
                {"noticeNextAt": {"$lte": _datetime(now_ms)}},
            ],
        }
        try:
            document = await self._collection.find_one_and_update(
                query,
                {"$set": {"noticeNextAt": _datetime(reserve_until_ms)}},
                sort=[("noticeNextAt", 1), ("_id", 1)],
                return_document=ReturnDocument.AFTER,
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _dispatch_from_document(document)

    async def clear_notice(self, entry_id: str) -> None:
        try:
            await self._collection.update_one(
                {"_id": entry_id},
                {"$unset": {"noticePending": "", "noticeAttempts": "", "noticeNextAt": ""}},
            )
        except Exception as error:
            raise _failure(error) from error

    async def schedule_notice_retry(self, entry_id: str, notice_attempts: int, next_at_ms: int) -> None:
        try:
            await self._collection.update_one(
                {"_id": entry_id},
                {"$set": {"noticeAttempts": notice_attempts, "noticeNextAt": _datetime(next_at_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error

    async def claim_lease(self, saga_id: str, owner: str, now_ms: int, until_ms: int) -> bool:
        if not owner:
            raise InvalidMessage("the MongoDB message store needs a non-empty claim owner")
        try:
            await self._leases.update_one(
                {"_id": saga_id, "until": {"$lt": _datetime(now_ms)}},
                {"$set": {"owner": owner, "until": _datetime(until_ms)}},
                upsert=True,
            )
        except DuplicateKeyError:
            return False
        except Exception as error:
            raise _failure(error) from error
        return True

    async def renew_lease(self, saga_id: str, owner: str, until_ms: int) -> bool:
        if not owner:
            raise InvalidMessage("the MongoDB message store needs a non-empty claim owner")
        try:
            result = await self._leases.update_one(
                {"_id": saga_id, "owner": owner},
                {"$set": {"until": _datetime(until_ms)}},
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.matched_count) == 1

    async def release_lease(self, saga_id: str, owner: str) -> None:
        if not owner:
            raise InvalidMessage("the MongoDB message store needs a non-empty claim owner")
        try:
            await self._leases.delete_one({"_id": saga_id, "owner": owner})
        except Exception as error:
            raise _failure(error) from error

    async def pending(self) -> int:
        try:
            return int(await self._collection.count_documents({"dispatchedAt": None, "failedAt": None}))
        except Exception as error:
            raise _failure(error) from error


def _dispatch_document(entry: SagaDispatchDocument) -> dict[str, Any]:
    document: dict[str, Any] = {
        "_id": entry.id,
        "sagaId": entry.saga_id,
        "seq": Int64(entry.seq),
        "kind": entry.kind.value,
        "type": entry.type_name,
        "payload": entry.payload,
        "headers": _headers(entry.headers),
        "createdAt": _datetime(entry.created_at_ms),
        "attempts": entry.attempts,
    }
    if entry.routing_key is not None:
        document["routingKey"] = entry.routing_key
    if entry.dispatched_at_ms is not None:
        document["dispatchedAt"] = _datetime(entry.dispatched_at_ms)
    if entry.next_attempt_at_ms is not None:
        document["nextAttemptAt"] = _datetime(entry.next_attempt_at_ms)
    if entry.failed_at_ms is not None:
        document["failedAt"] = _datetime(entry.failed_at_ms)
    if entry.failure_reason is not None:
        document["failureReason"] = entry.failure_reason.value
    if entry.failure_message is not None:
        document["failureMessage"] = entry.failure_message
    if entry.notice_pending is not None:
        document["noticePending"] = entry.notice_pending
    if entry.notice_attempts is not None:
        document["noticeAttempts"] = entry.notice_attempts
    if entry.notice_next_at_ms is not None:
        document["noticeNextAt"] = _datetime(entry.notice_next_at_ms)
    return document


def _dispatch_from_document(document: Mapping[str, Any]) -> SagaDispatchDocument:
    def optional_ms(name: str) -> int | None:
        value = document.get(name)
        return None if value is None else _ms_value(value)

    return SagaDispatchDocument(
        id=str(document["_id"]),
        saga_id=str(document["sagaId"]),
        seq=int(document["seq"]),
        kind=DispatchKind(str(document["kind"])),
        type_name=str(document["type"]),
        payload=str(document["payload"]),
        headers=_read_headers(document.get("headers")),
        routing_key=None if document.get("routingKey") is None else str(document["routingKey"]),
        created_at_ms=_ms_value(document["createdAt"]),
        dispatched_at_ms=optional_ms("dispatchedAt"),
        attempts=int(document.get("attempts", 0)),
        next_attempt_at_ms=optional_ms("nextAttemptAt"),
        failed_at_ms=optional_ms("failedAt"),
        failure_reason=(
            None if document.get("failureReason") is None else FailureReason(str(document["failureReason"]))
        ),
        failure_message=None if document.get("failureMessage") is None else str(document["failureMessage"]),
        notice_pending=None if document.get("noticePending") is None else bool(document["noticePending"]),
        notice_attempts=None if document.get("noticeAttempts") is None else int(document["noticeAttempts"]),
        notice_next_at_ms=optional_ms("noticeNextAt"),
    )


class _MongoDeadlines:
    """``deadlines``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[DEADLINES_COLLECTION]

    async def insert(self, deadline: DeadlineDocument, *, tx: Tx | None = None) -> None:
        session = self._store._session(tx)
        try:
            await self._collection.insert_one(_deadline_document(deadline), session=session)
        except Exception as error:
            raise _failure(error) from error

    async def find_scheduled(self, deadline_id: str, *, tx: Tx | None = None) -> DeadlineDocument | None:
        session = self._store._session(tx)
        try:
            document = await self._collection.find_one(
                {"_id": deadline_id, "status": DeadlineStatus.SCHEDULED.value}, session=session
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _deadline_from_document(document)

    async def cancel(self, saga_id: str, deadline_id: str, now_ms: int, *, tx: Tx | None = None) -> None:
        await self._cancel({"_id": deadline_id, "sagaId": saga_id}, now_ms, tx)

    async def cancel_by_name(self, saga_id: str, name: str, now_ms: int, *, tx: Tx | None = None) -> None:
        await self._cancel({"sagaId": saga_id, "name": name}, now_ms, tx)

    async def cancel_all(self, saga_id: str, now_ms: int, *, tx: Tx | None = None) -> None:
        await self._cancel({"sagaId": saga_id}, now_ms, tx)

    async def _cancel(self, query: dict[str, Any], now_ms: int, tx: Tx | None) -> None:
        session = self._store._session(tx)
        query = {**query, "status": DeadlineStatus.SCHEDULED.value}
        try:
            await self._collection.update_many(
                query,
                {"$set": {"status": DeadlineStatus.CANCELLED.value, "finishedAt": _datetime(now_ms)}},
                session=session,
            )
        except Exception as error:
            raise _failure(error) from error

    async def mark_fired(self, deadline_id: str, now_ms: int, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            result = await self._collection.update_one(
                {"_id": deadline_id, "status": DeadlineStatus.SCHEDULED.value},
                {"$set": {"status": DeadlineStatus.FIRED.value, "finishedAt": _datetime(now_ms)}},
                session=session,
            )
        except Exception as error:
            raise _failure(error) from error
        return int(result.modified_count) == 1

    async def claim_due(self, owner: str, now_ms: int, claimed_until_ms: int) -> DeadlineDocument | None:
        if not owner:
            raise InvalidMessage("the MongoDB message store needs a non-empty claim owner")
        at = _datetime(now_ms)
        try:
            document = await self._collection.find_one_and_update(
                {
                    "status": DeadlineStatus.SCHEDULED.value,
                    "dueAt": {"$lte": at},
                    "$or": [{"claimedUntil": None}, {"claimedUntil": {"$lt": at}}],
                },
                {"$set": {"claimedBy": owner, "claimedUntil": _datetime(claimed_until_ms)}},
                sort=[("dueAt", 1), ("_id", 1)],
                return_document=ReturnDocument.AFTER,
            )
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _deadline_from_document(document)

    async def count_overdue_by_name(self, now_ms: int) -> dict[str, int]:
        try:
            cursor = await self._collection.aggregate(
                [
                    {
                        "$match": {
                            "status": DeadlineStatus.SCHEDULED.value,
                            "dueAt": {"$lte": _datetime(now_ms)},
                        }
                    },
                    {"$group": {"_id": "$name", "n": {"$sum": 1}}},
                ]
            )
            documents = await cursor.to_list(length=None)
        except Exception as error:
            raise _failure(error) from error
        return {str(document["_id"]): int(document["n"]) for document in documents}


def _deadline_document(deadline: DeadlineDocument) -> dict[str, Any]:
    document: dict[str, Any] = {
        "_id": deadline.id,
        "sagaType": deadline.saga_type,
        "sagaId": deadline.saga_id,
        "name": deadline.name,
        "dueAt": _datetime(deadline.due_at_ms),
        "status": deadline.status.value,
    }
    if deadline.payload is not None:
        document["payload"] = deadline.payload
    if deadline.payload_type is not None:
        document["payloadType"] = deadline.payload_type
    if deadline.correlation_id:
        document["correlationId"] = deadline.correlation_id
    if deadline.claimed_by is not None:
        document["claimedBy"] = deadline.claimed_by
    if deadline.claimed_until_ms is not None:
        document["claimedUntil"] = _datetime(deadline.claimed_until_ms)
    if deadline.finished_at_ms is not None:
        document["finishedAt"] = _datetime(deadline.finished_at_ms)
    return document


def _deadline_from_document(document: Mapping[str, Any]) -> DeadlineDocument:
    def optional_ms(name: str) -> int | None:
        value = document.get(name)
        return None if value is None else _ms_value(value)

    return DeadlineDocument(
        id=str(document["_id"]),
        saga_type=str(document["sagaType"]),
        saga_id=str(document["sagaId"]),
        name=str(document["name"]),
        payload=None if document.get("payload") is None else str(document["payload"]),
        payload_type=None if document.get("payloadType") is None else str(document["payloadType"]),
        due_at_ms=_ms_value(document["dueAt"]),
        status=DeadlineStatus(str(document["status"])),
        claimed_by=None if document.get("claimedBy") is None else str(document["claimedBy"]),
        claimed_until_ms=optional_ms("claimedUntil"),
        finished_at_ms=optional_ms("finishedAt"),
        correlation_id=None if not document.get("correlationId") else str(document["correlationId"]),
    )


class _MongoFailures:
    """``saga_failures``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    @property
    def _collection(self) -> AsyncCollection[Any]:
        return self._store.database[SAGA_FAILURES_COLLECTION]

    async def find(self, failure_id: str, *, tx: Tx | None = None) -> SagaFailureDocument | None:
        session = self._store._session(tx)
        try:
            document = await self._collection.find_one({"_id": failure_id}, session=session)
        except Exception as error:
            raise _failure(error) from error
        return None if document is None else _failure_from_document(document)

    async def save(self, failure: SagaFailureDocument, *, tx: Tx | None = None) -> None:
        session = self._store._session(tx)
        try:
            await self._collection.replace_one(
                {"_id": failure.id}, _failure_document(failure), upsert=True, session=session
            )
        except Exception as error:
            raise _failure(error) from error

    async def delete(self, failure_id: str, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            result = await self._collection.delete_one({"_id": failure_id}, session=session)
        except Exception as error:
            raise _failure(error) from error
        return int(result.deleted_count) == 1

    async def failed_again(
        self, failure_id: str, error: str, attempts: int, now_ms: int, *, tx: Tx | None = None
    ) -> bool:
        session = self._store._session(tx)
        try:
            result = await self._collection.update_one(
                {"_id": failure_id},
                {
                    "$inc": {"attempts": attempts},
                    "$set": {"error": error, "lastFailedAt": _datetime(now_ms)},
                },
                session=session,
            )
        except Exception as cause:
            raise _failure(cause) from cause
        return int(result.matched_count) == 1

    async def list(self, saga_type: str | None = None, *, tx: Tx | None = None) -> builtins.list[SagaFailureDocument]:
        session = self._store._session(tx)
        query: dict[str, Any] = {} if saga_type is None else {"sagaType": saga_type}
        try:
            documents = (
                await self._collection.find(query, session=session)
                .sort([("lastFailedAt", 1), ("_id", 1)])
                .to_list(length=None)
            )
        except Exception as error:
            raise _failure(error) from error
        return [_failure_from_document(document) for document in documents]


def _failure_document(failure: SagaFailureDocument) -> dict[str, Any]:
    return {
        "_id": failure.id,
        "sagaType": failure.saga_type,
        "eventId": failure.event_id,
        "eventType": failure.event_type,
        "payload": failure.payload,
        "headers": _headers(failure.headers),
        "error": failure.error,
        "attempts": failure.attempts,
        "firstFailedAt": _datetime(failure.first_failed_at_ms),
        "lastFailedAt": _datetime(failure.last_failed_at_ms),
    }


def _failure_from_document(document: Mapping[str, Any]) -> SagaFailureDocument:
    return SagaFailureDocument(
        id=str(document["_id"]),
        saga_type=str(document["sagaType"]),
        event_id=str(document["eventId"]),
        event_type=str(document["eventType"]),
        payload=str(document["payload"]),
        headers=_read_headers(document.get("headers")),
        error=str(document["error"]),
        attempts=int(document.get("attempts", 0)),
        first_failed_at_ms=_ms_value(document["firstFailedAt"]),
        last_failed_at_ms=_ms_value(document["lastFailedAt"]),
    )


class _MongoMarkers:
    """The saga stage's markers in ``processed_events``."""

    def __init__(self, store: MongoStore) -> None:
        self._store = store

    async def exists(self, marker_id: str, *, tx: Tx | None = None) -> bool:
        session = self._store._session(tx)
        try:
            document = await self._store._processed_collection.find_one(
                {"_id": marker_id}, projection={"_id": 1}, session=session
            )
        except Exception as error:
            raise _failure(error) from error
        return document is not None

    async def insert(self, marker_id: str, type_name: str, now_ms: int, *, tx: Tx | None = None) -> None:
        session = self._store._session(tx)
        try:
            await self._store._processed_collection.insert_one(
                {"_id": marker_id, "type": type_name, "processedAt": _datetime(now_ms)},
                session=session,
            )
        except Exception as error:
            raise _failure(error) from error


def _datetime(milliseconds: int) -> datetime:
    """Epoch milliseconds as a BSON date: naive UTC, as the drivers read and write dates by default."""
    return _EPOCH + timedelta(milliseconds=milliseconds)


def _ms_value(value: object) -> int:
    """A stored date as epoch milliseconds."""
    if isinstance(value, datetime):
        moment = value if value.tzinfo is None else value.astimezone(UTC).replace(tzinfo=None)
        delta = moment - _EPOCH
        return (delta.days * 86_400 + delta.seconds) * 1000 + delta.microseconds // 1000
    if isinstance(value, int):
        return value
    raise MessageStoreFailed(f"the MongoDB message store cannot read a time: {value!r}")


def _milliseconds(seconds: float) -> int:
    """``seconds`` in whole milliseconds, capped at the signed 64-bit range."""
    try:
        return min(int(seconds * 1000), 2**63 - 1)
    except (OverflowError, ValueError):
        return 2**63 - 1


def _failure(error: BaseException) -> BaseException:
    """What a driver error means to the store: a duplicate key, a write conflict or a transient transaction error is a
    :class:`snodra.MessageStoreConflict` (a retry of the whole attempt resolves it); every other error is a
    :class:`snodra.MessageStoreFailed`."""
    if isinstance(error, InvalidMessage | Conflict | MessageStoreFailed):
        return error
    if isinstance(error, DuplicateKeyError):
        return Conflict(str(error))
    if isinstance(error, OperationFailure):
        if (
            error.code in (DUPLICATE_KEY, WRITE_CONFLICT)
            or error.has_error_label(TRANSIENT_TRANSACTION)
            or error.has_error_label("UnknownTransactionCommitResult")
        ):
            return Conflict(str(error))
        return MessageStoreFailed(f"the MongoDB message store: {error}")
    if isinstance(error, PyMongoError):
        return MessageStoreFailed(f"the MongoDB message store: {error}")
    return MessageStoreFailed(f"the MongoDB message store: {error}")


__all__ = [
    "COLLECTIONS",
    "DEFAULT_DEADLINES_RETENTION",
    "DEFAULT_EXTERNAL_CALLS_RETENTION",
    "DEFAULT_IDEMPOTENCY_RETENTION",
    "DEFAULT_OUTBOX_RETENTION",
    "DEFAULT_SAGAS_DISPATCH_RETENTION",
    "DEFAULT_SAGAS_ENDED_RETENTION",
    "DEFAULT_SAGAS_FAILED_RETENTION",
    "NAME",
    "MongoConfig",
    "MongoStore",
    "StoreLifecycle",
]
