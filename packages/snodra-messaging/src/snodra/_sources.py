"""External topic sources: a partner's own topic, read in a subscription of this service's, each record translated into
one of this service's events and applied once, locally.

A source is a provider (:class:`ExternalSourceProvider`: an event-store add-on's subscription over the partner's
source, the Kafka add-on's ``KafkaExternalSource`` for a partner's Kafka topic) and a translator
(:data:`ExternalTranslator`), registered with :meth:`snodra.App.external_source`. The core reads it: one reader per
source, the translation, the retries, the dedupe id and the local dispatch (the event handlers of every processor,
then the sagas; never the event store) are the core's.
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from types import MappingProxyType
from typing import Never, Protocol, runtime_checkable

from snodra._backoff import next_wait
from snodra._codec import Codec
from snodra._durations import duration_text
from snodra._errors import DecodeError
from snodra._eventstore import Assigned, Delivery, EventStoreSubscription, Revoked
from snodra._ingress import external_headers
from snodra._local_dispatch import LocalEventDispatcher
from snodra._messages import type_name, type_version

log = logging.getLogger(__name__)


@dataclass(frozen=True, slots=True)
class ExternalRecord:
    """One record of a partner's source, as a translator reads it: the ``source`` it was read from (a topic on Kafka),
    its ``key``, ``headers`` (UTF-8 text) and ``payload`` as the partner produced them, and where it sits in the
    source: ``segment`` and ``position``, the event store's opaque strings (a partition and an offset in decimal on
    Kafka). Its ``repr`` names the payload's size, never its bytes; its hash leaves the headers out."""

    source: str
    key: str | None
    headers: Mapping[str, str] = field(hash=False)
    payload: bytes
    segment: str
    position: str

    def __repr__(self) -> str:
        return (
            f"ExternalRecord(source={self.source!r}, key={self.key!r}, headers={dict(self.headers)!r}, "
            f"payload={len(self.payload)} bytes, segment={self.segment!r}, position={self.position!r})"
        )


@dataclass(frozen=True, slots=True)
class TranslatedEvent:
    """What a record became: the ``event`` (an instance of a ``@message_type`` class) and, optionally, the key the
    partner's own id gives it. The dedupe id of the local dispatch is ``<source name>:<dedupe_key>``, by default (no
    key, or a blank one) ``<source name>:<segment>:<position>``: two records with one dedupe key are applied once."""

    event: object
    dedupe_key: str | None = None


ExternalTranslator = Callable[[ExternalRecord], TranslatedEvent | None]
"""Turns a record of a partner's source into one of this service's events: ``None`` ignores the record (it is
acknowledged, nothing runs and no marker is written). An exception retries the record, as the event processors do,
then skips it; a :class:`snodra.DecodeError` (a record that can never be read) skips it at once.

A plain, cheap function: it runs on the event loop, between two awaits of the reader. An ``async`` one is refused when
the source is registered."""


@runtime_checkable
class ExternalSourceProvider(Protocol):
    """A partner's source an event-store add-on reads, whatever the service's own event store is: a subscription of
    its own over the partner's source.

    Optionally, a provider made for one source carries its name as a ``name`` string attribute (the Kafka add-on's
    ``KafkaExternalSource`` does): :meth:`snodra.App.external_source` then refuses to register it under another name. A
    provider whose ``name`` means something else must not be given a string ``name`` attribute."""

    @property
    def source(self) -> str:
        """The partner's source it reads (:attr:`ExternalRecord.source`; a topic on Kafka)."""
        ...

    @property
    def subscription(self) -> str:
        """The name of the subscription it reads in (a consumer group on Kafka), for the logs."""
        ...

    async def subscribe(self) -> EventStoreSubscription:
        """Joins the subscription as one more instance (see :class:`snodra.EventStoreSubscription`: an error from
        ``next`` ends it, and the core subscribes again). Never creates the partner's source."""
        ...


@dataclass(frozen=True, slots=True)
class ExternalSource:
    """One registered source: its name, its provider and its translator."""

    name: str
    provider: ExternalSourceProvider
    translate: ExternalTranslator


@dataclass(slots=True)
class _Reading:
    """One subscription's read: whether it handed out a record (a failure after one starts the backoff over)."""

    delivered: bool = False


def _cancelling() -> bool:
    """Whether the current task is being cancelled (a ``CancelledError`` from elsewhere is a failure)."""
    task = asyncio.current_task()
    return task is not None and task.cancelling() > 0


class ExternalSources:
    """The readers of an app's external sources: one task per source, started with the event processors and stopped
    with them.

    Each reader subscribes, reads until the subscription fails, closes it and subscribes again after a backoff (from
    ``resubscribe_min`` doubling to ``resubscribe_max``; it starts over after a subscription that delivered a record or
    lived ``resubscribe_stable`` seconds). Every record is translated and dispatched locally, then acknowledged (a
    failed acknowledgement is logged and the reading goes on): a
    translator or dispatch failure is tried again ``backoff`` seconds later, up to ``max_attempts`` invocations in all,
    then logged (never the payload) and skipped; a :class:`snodra.DecodeError` skips it at once. Nothing is ever
    dead-lettered. A reader ended by a ``BaseException`` that is not an ``Exception`` (nothing the reader retries)
    stays stopped and is listed in :attr:`stopped`.
    """

    def __init__(
        self,
        sources: Mapping[str, ExternalSource],
        *,
        local: LocalEventDispatcher,
        codec: Codec,
        max_attempts: int,
        backoff: float,
        resubscribe_min: float,
        resubscribe_max: float,
        resubscribe_stable: float,
    ) -> None:
        if max_attempts < 1:
            raise ValueError(f"the attempts of an external source's record must be at least 1, got {max_attempts}")
        self._sources = dict(sources)
        self._local = local
        self._codec = codec
        self._max_attempts = max_attempts
        self._backoff = backoff
        self._resubscribe_min = resubscribe_min
        self._resubscribe_max = resubscribe_max
        self._resubscribe_stable = resubscribe_stable
        self._tasks: list[asyncio.Task[None]] = []
        self._stopped: set[str] = set()

    @property
    def stopped(self) -> frozenset[str]:
        """The sources whose reader a ``BaseException`` ended: nothing reads them until the app is started again."""
        return frozenset(self._stopped)

    def start(self) -> list[asyncio.Task[None]]:
        """Starts one reader per source and returns their tasks."""
        for source in self._sources.values():
            self._tasks.append(asyncio.create_task(self._run(source), name=f"snodra:source:{source.name}"))
        if self._sources:
            log.info(
                "External sources started: %s",
                ", ".join(
                    f"{s.name} -> {s.provider.source} ({s.provider.subscription})" for s in self._sources.values()
                ),
            )
        return list(self._tasks)

    def tasks(self) -> list[asyncio.Task[None]]:
        """The readers' tasks (the app cancels them when it stops)."""
        return list(self._tasks)

    async def _run(self, source: ExternalSource) -> None:
        try:
            await self._read(source)
        except asyncio.CancelledError:
            raise
        except BaseException as error:
            self._stopped.add(source.name)
            log.error(
                "External source %s stopped reading until the app is started again: %s: %s",
                source.name,
                type(error).__name__,
                error,
            )
            if isinstance(error, KeyboardInterrupt | SystemExit):
                raise

    async def _read(self, source: ExternalSource) -> None:
        """Subscribes, reads until the subscription fails, and subscribes again after a backoff."""
        provider = source.provider
        wait = self._resubscribe_min
        while True:
            started = time.monotonic()
            reading = _Reading()
            subscription: EventStoreSubscription | None = None
            trouble: BaseException
            try:
                subscription = await provider.subscribe()
                await self._read_subscription(source, subscription, reading)
            except asyncio.CancelledError as error:
                if _cancelling():
                    raise
                trouble = error
            except Exception as error:
                trouble = error
            finally:
                if subscription is not None:
                    try:
                        await subscription.close()
                    except asyncio.CancelledError:
                        if _cancelling():
                            raise
                    except Exception as error:
                        log.warning("External source %s: closing its subscription failed: %s", source.name, error)
            if reading.delivered or time.monotonic() - started >= self._resubscribe_stable:
                wait = self._resubscribe_min
            log.warning(
                "External source %s: the subscription %s failed, subscribing again in %s: %s",
                source.name,
                provider.subscription,
                duration_text(wait),
                trouble,
            )
            await asyncio.sleep(wait)
            wait = next_wait(wait, self._resubscribe_min, self._resubscribe_max)

    async def _read_subscription(
        self, source: ExternalSource, subscription: EventStoreSubscription, reading: _Reading
    ) -> Never:
        """Reads until the subscription fails (it raises) or the reader is cancelled. A record is acknowledged only
        after it was applied, ignored or given up."""
        while True:
            try:
                event = await subscription.next()
            except Exception:
                # The subscription's own account of what went wrong, before it is closed and joined again.
                trouble = subscription.take_error()
                if trouble is not None:
                    log.warning("External source %s: %s", source.name, trouble)
                raise
            if isinstance(event, Assigned):
                log.info(
                    "External source %s: segments %s of %s assigned",
                    source.name,
                    list(event.segments),
                    source.provider.source,
                )
            elif isinstance(event, Revoked):
                log.info(
                    "External source %s: segments %s of %s revoked",
                    source.name,
                    list(event.segments),
                    source.provider.source,
                )
            else:
                reading.delivered = True
                await self._take(source, event)
                await self._ack(source, subscription, event)
            trouble = subscription.take_error()
            if trouble is not None:
                log.warning("External source %s: %s", source.name, trouble)

    async def _ack(self, source: ExternalSource, subscription: EventStoreSubscription, delivery: Delivery) -> None:
        """Acknowledges a record; a failed acknowledgement is logged and the reading goes on. A later acknowledgement
        covers it, and if none does the record comes again and its markers make it a no-op."""
        try:
            await subscription.ack(delivery.segment, delivery.position)
        except asyncio.CancelledError as error:
            if _cancelling():
                raise
            self._ack_failed(source, delivery, error)
        except Exception as error:
            self._ack_failed(source, delivery, error)

    def _ack_failed(self, source: ExternalSource, delivery: Delivery, error: BaseException) -> None:
        log.warning(
            "External source %s: acknowledging %s-%s@%s failed, it may come again: %s",
            source.name,
            source.provider.source,
            delivery.segment,
            delivery.position,
            error,
        )

    async def _take(self, source: ExternalSource, delivery: Delivery) -> None:
        """Translates and dispatches one record with its attempts; returns once it was applied, ignored or given up."""
        attempts = 0
        while True:
            attempts += 1
            # A fresh record for every attempt: what an earlier attempt's translator did to it cannot reach this one.
            record = ExternalRecord(
                source=source.provider.source,
                key=delivery.key,
                headers=MappingProxyType(dict(delivery.headers)),
                payload=bytes(delivery.payload),
                segment=delivery.segment,
                position=delivery.position,
            )
            failure: BaseException
            try:
                await self._handle(source, record)
                return
            except asyncio.CancelledError as error:
                if _cancelling():
                    raise  # a stop: not acknowledged, read again by the next reader of the subscription
                failure = error
            except Exception as error:
                failure = error
            if isinstance(failure, DecodeError) or attempts >= self._max_attempts:
                log.error(
                    "Giving up on a record of external source %s at %s-%s@%s after %d attempts: %s: %s",
                    source.name,
                    source.provider.source,
                    delivery.segment,
                    delivery.position,
                    attempts,
                    type(failure).__qualname__,
                    failure,
                )
                return
            log.warning(
                "A record of external source %s at %s-%s@%s failed on attempt %d, retrying: %s: %s",
                source.name,
                source.provider.source,
                delivery.segment,
                delivery.position,
                attempts,
                type(failure).__qualname__,
                failure,
            )
            await asyncio.sleep(self._backoff)

    async def _handle(self, source: ExternalSource, record: ExternalRecord) -> None:
        translated = source.translate(record)
        if inspect.isawaitable(translated):
            close = getattr(translated, "close", None)
            if callable(close):
                close()  # never awaited: closed here, so no "never awaited" warning comes later
            raise TypeError(
                f"the translator of external source {source.name!r} returned an awaitable: a translator is a plain "
                "function returning a TranslatedEvent or None, never an async one"
            )
        if translated is None:
            log.debug(
                "External source %s ignored the record at %s-%s@%s",
                source.name,
                record.source,
                record.segment,
                record.position,
            )
            return
        if not isinstance(translated, TranslatedEvent):
            raise TypeError(
                f"the translator of external source {source.name!r} returned {type(translated).__qualname__}: "
                "return a TranslatedEvent, or None to ignore the record"
            )
        event = translated.event
        if isinstance(event, type):
            raise TypeError(f"a TranslatedEvent holds an event, not the class {event.__qualname__}")
        key = translated.dedupe_key
        dedupe_id = f"{source.name}:{key if key is not None and key.strip() else f'{record.segment}:{record.position}'}"
        type_ = type_name(event)
        headers = external_headers(
            record.headers, dedupe_id=dedupe_id, type_=type_, source=source.name, version=type_version(event)
        )
        await self._local.dispatch(dedupe_id, type_, self._codec.encode(event), headers)


__all__ = [
    "ExternalRecord",
    "ExternalSource",
    "ExternalSourceProvider",
    "ExternalSources",
    "ExternalTranslator",
    "TranslatedEvent",
]
