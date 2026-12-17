"""The service's event processors: one consumer per processor, their status and their pause.

:meth:`snodra.App.start` builds one :class:`EventConsumer` per processor with a handler (``default`` first, then the
named ones) and this manager starts them as their ``processor_control`` documents say: a processor whose document is
paused consumes nothing without leaving its subscription, one under an unexpired reset lock does not join at all, and a
document is read again every :data:`~snodra._timings.Timings.processor_control_poll` seconds, so a pause made through
another instance (or through the hub, which wrote that instance's document) reaches this one too.

The status (:meth:`statuses`) is built from memory and never waits: it calls each consumer's non-blocking status and
asks a single background task to refresh the dead-letter counts (every
:data:`~snodra._timings.Timings.dead_letter_sample` seconds, and after a park) so a store read never delays a hub frame.

Pause and resume are persisted before they take effect here: the document is the source of truth, and an instance that
missed a control request converges on its next poll.

See https://snodra.damoreira.com/docs/library-authors/protocol/ ("Processor status", "Processor control").
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable

from snodra._codec import Codec
from snodra._consumer import EventConsumer
from snodra._deadletters import EVENT_STORE, DeadLetters, bounded
from snodra._durations import duration_text
from snodra._errors import ConfigurationError
from snodra._events import EventRegistry
from snodra._eventstore import Capability, EventStore
from snodra._hubpb import hub_pb2
from snodra._reset import ResetMachine
from snodra._saga_runtime import SagaRuntime
from snodra._settings import Settings
from snodra._store import MessageStore, ProcessorControlState, Unsupported
from snodra._telemetry import Telemetry
from snodra._timings import Timings

log = logging.getLogger(__name__)

LOCAL: str = "local"
"""``paused_by`` of a pause made through this instance's own API (the control id of a hub request otherwise)."""


class Processors:
    """The event processors this instance runs, their consumers, status and control documents."""

    def __init__(
        self,
        *,
        service: str,
        store: MessageStore,
        events: EventStore,
        registry: EventRegistry,
        codec: Codec,
        settings: Settings,
        timings: Timings,
        clock: Callable[[], int],
        letters: DeadLetters,
        sagas: SagaRuntime | None = None,
        telemetry: Telemetry | None = None,
    ) -> None:
        self._store = store
        self._clock = clock
        self._settings = settings
        self._timings = timings
        names = list(registry.processors())
        if sagas is not None and "default" not in names:
            names.insert(0, "default")
        self._names: tuple[str, ...] = tuple(names)
        mode = settings.dead_letter_mode
        if mode == EVENT_STORE and not events.supports(Capability.NATIVE_DEAD_LETTER):
            raise ConfigurationError(
                "dead_letter_mode (SNODRA_EVENTS_DEAD_LETTER_MODE) is event-store, but the event store "
                f"{events.name} does not declare the capability {Capability.NATIVE_DEAD_LETTER.value}: configure "
                "collection or log, or an event store that keeps its own dead letters"
            )
        self._letters = letters
        letters.attach(self._names)
        self._consumers: dict[str, EventConsumer] = {
            name: EventConsumer(
                service=service,
                processor=name,
                store=store,
                events=events,
                registry=registry,
                source=settings.events_source,
                codec=codec,
                max_attempts=settings.consumer_max_attempts,
                backoff=timings.event_handler_backoff,
                resubscribe_min=timings.event_resubscribe_min,
                resubscribe_max=timings.event_resubscribe_max,
                resubscribe_stable=timings.event_resubscribe_stable,
                dead_letter_mode=mode,
                dead_letter_retention_ms=int(settings.dead_letter_retention * 1000),
                dead_letter_publish_timeout=timings.dead_letter_publish_timeout,
                clock=clock,
                saga_runtime=sagas if name == "default" else None,
                extra_event_types=tuple(sagas.event_types) if name == "default" and sagas is not None else (),
                telemetry=telemetry,
            )
            for name in self._names
        }
        self._versions: dict[str, int] = {name: 0 for name in self._names}
        self.reset = ResetMachine(
            self,
            store,
            events,
            registry,
            clock,
            execute_limit=timings.reset_execute_limit,
            lease_extension=timings.reset_lease_extension,
            finished_kept=timings.reset_finished_kept,
        )
        self._consumer_tasks: dict[str, asyncio.Task[None]] = {}
        self._tasks: list[asyncio.Task[None]] = []
        self._poll_interval = timings.processor_control_poll
        self._sample_interval_ms = int(timings.dead_letter_sample * 1000)
        self._last_sample_ms = 0
        self._sample_wake = asyncio.Event()
        self._running = False
        self._polls = 0  # completed poll passes (the tests use it to wait for a poll without sleeping)

    @property
    def names(self) -> tuple[str, ...]:
        """The processors this instance runs, ``default`` first, then the named ones."""
        return self._names

    @property
    def prepare_bound(self) -> float:
        """The longest a reset prepare or a control-poll stop waits for a processor to stop (seconds)."""
        return self._timings.prepare_bound

    @property
    def dead_letters(self) -> DeadLetters:
        """The admin side of the dead letters (mode ``collection``)."""
        return self._letters

    def consumer(self, processor: str) -> EventConsumer:
        """The consumer of ``processor``."""
        return self._consumers[processor]

    def runs(self, processor: str) -> bool:
        """Whether this instance runs ``processor``."""
        return processor in self._consumers

    def bump(self, processor: str) -> None:
        """Counts a change made here: a control document read before it must not be applied over it."""
        self._versions[processor] += 1

    async def start(self) -> None:
        """Reads the control documents, starts the processors they let run, then polls and samples."""
        self._running = True
        try:
            await self._read_and_apply(initial=True)
        except ConfigurationError:
            raise
        except Exception:
            log.warning(
                "could not start the event processors as their control documents say; a poll retries", exc_info=True
            )
        self._tasks.append(asyncio.create_task(self._poll(), name="snodra:processors:control"))
        self._tasks.append(asyncio.create_task(self._sample(), name="snodra:processors:sample"))

    def tasks(self) -> list[asyncio.Task[None]]:
        """The manager's task and every running consumer's."""
        return [*self._tasks, *self._consumer_tasks.values()]

    async def stop(self) -> None:
        """Stops polling and sampling; the app cancels :meth:`tasks` too."""
        self._running = False
        self._sample_wake.set()

    # ---- pause and resume ----------------------------------------------------------------------

    async def pause(self, processor: str) -> None:
        """Pauses ``processor`` on every instance (its document says so), paused by ``local``."""
        await self.set_paused(processor, True, LOCAL)

    async def resume(self, processor: str) -> None:
        """Resumes ``processor`` on every instance."""
        await self.set_paused(processor, False, LOCAL)

    async def set_paused(self, processor: str, paused: bool, by: str) -> None:
        """Persists the pause (``by`` a control id or ``local``) and applies it here now."""
        consumer = self._consumers[processor]
        # The write, the count and the consumer change run without an await between them: a poll that read the old
        # document before the write applies it before this change, which then wins; one that read after the write sees
        # the new document or skips on the count.
        await bounded(self._store.control.set_paused(processor, paused, by, self._clock()))
        self._versions[processor] += 1
        if paused != consumer.paused:
            consumer.pause() if paused else consumer.resume()
            log.info("Processor %s %s (%s)", processor, "paused" if paused else "resumed", by)

    # ---- status --------------------------------------------------------------------------------

    def statuses(self) -> list[hub_pb2.ProcessorStatus]:
        """One ``ProcessorStatus`` per started processor, built from memory; never blocks."""
        views = [
            consumer.status() for consumer in self._consumers.values() if consumer.was_started or consumer.operation_id
        ]
        self._kick_sample()
        return views

    def _kick_sample(self) -> None:
        """Asks the sampler to refresh what needs the store, without waiting for it."""
        if not self._running:
            return
        now = self._clock()
        if now - self._last_sample_ms >= self._sample_interval_ms or any(
            consumer.parked_dirty for consumer in self._consumers.values()
        ):
            self._sample_wake.set()

    async def _sample(self) -> None:
        """Samples the dead-letter counts every ``dead_letter_sample`` seconds and after a park."""
        while True:
            await self._sample_wake.wait()
            self._sample_wake.clear()
            if not self._running:
                return
            now = self._clock()
            force = now - self._last_sample_ms >= self._sample_interval_ms
            for consumer in self._consumers.values():
                if not force and not consumer.parked_dirty:
                    continue
                try:
                    await consumer.sample_dead_letters(force)
                except asyncio.CancelledError:
                    raise
                except Exception as error:
                    log.debug("could not count the dead letters of processor %s: %s", consumer.processor, error)
            if force:
                self._last_sample_ms = now

    # ---- the control documents -----------------------------------------------------------------

    async def _poll(self) -> None:
        """Reads the control documents every poll interval and applies what changed."""
        while True:
            await asyncio.sleep(self._poll_interval)
            if not self._running:
                return
            self._polls += 1
            try:
                await self._read_and_apply(initial=False)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning(
                    "could not apply the processor control documents; keeping the processors as they are", exc_info=True
                )

    async def _read_and_apply(self, *, initial: bool) -> None:
        """Reads every processor's document, then applies those no change of this instance overtook meanwhile."""
        versions = dict(self._versions)
        documents: dict[str, ProcessorControlState] = {}
        try:
            try:
                control = self._store.control
            except Exception as error:
                raise ConfigurationError(
                    f"the message store {self._store.name!r} has no processor-control port ({type(error).__name__}: "
                    f"{error}); the event processors' pause, resume and reset need it: use a store that has it"
                ) from error
            for name in self._names:
                try:
                    documents[name] = await control.get(name)
                except Unsupported as error:
                    raise ConfigurationError(
                        f"the message store {self._store.name!r} has no processor-control port "
                        f"({type(error).__name__}: {error}); the event processors' pause, resume and reset need it: "
                        "use a store that has it"
                    ) from error
        except asyncio.CancelledError:
            raise
        except ConfigurationError:
            raise
        except Exception:
            if initial:
                log.warning(
                    "could not read the processor control documents: no event processor starts until a poll reads them"
                )
            else:
                log.warning("could not read the processor control documents, keeping the processors as they are")
            return
        for name in self._names:
            if name not in documents:
                continue
            if self._versions[name] != versions[name]:
                continue  # read before a change made here: it would undo it
            try:
                await self._apply(name, documents[name], initial=initial)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.warning("could not apply the control document of processor %s", name, exc_info=True)

    async def _apply(self, processor: str, document: ProcessorControlState, *, initial: bool) -> None:
        """Applies one document: the pause, the lock that keeps the processor out of its subscription, its ranges."""
        consumer = self._consumers[processor]
        version = self._versions[processor]
        now = self._clock()
        held = await self.reset.converge_held(processor, document, now)
        if self._versions[processor] != version:
            # A reset action (or another change here) landed while the document was applied: its own fresh state wins,
            # and this possibly stale document must not start the consumer under a new lock.
            return
        if document.paused != consumer.paused:
            consumer.pause() if document.paused else consumer.resume()
            log.info("Processor %s %s (processor_control)", processor, "paused" if document.paused else "resumed")
        operation = document.operation
        foreign = operation if operation is not None and operation.holds_at(now) and operation.id != held else None
        consumer.operation_id = held or ("" if foreign is None else foreign.id)
        consumer.set_replay(document.replay)
        await self.set_running(
            processor,
            held is None and foreign is None,
            initial=initial,
            why=None if foreign is None else f"reset operation {foreign.id} holds its lock",
        )
        await self._remove_passed(processor, now)

    async def set_running(
        self,
        processor: str,
        run: bool,
        *,
        initial: bool = False,
        why: str | None = None,
        arrived: float | None = None,
    ) -> bool:
        """Starts or stops one consumer, as the documents say (a stopped one stays in no subscription).

        A stop waits at most :attr:`Timings.prepare_bound` (8 s, measured from ``arrived`` when given) for the reader
        and the record in hand; a handler still running at ``prepare_cancel_after`` (5 s) is cancelled (its
        transaction rolled back and the record unacknowledged). True when nothing of the processor runs any more;
        false when a reader outlived the bound and is left behind, already told to stop (it is never joined by a
        second reader: a later start waits for it to end)."""
        task = self._consumer_tasks.get(processor)
        alive = task is not None and not task.done()
        if run:
            if alive:
                return True  # a reader is running (or left behind to stop): never start a second one beside it
            self._consumer_tasks[processor] = self._consumers[processor].start()
            return True
        if task is not None and not alive:
            if self._consumer_tasks.get(processor) is task:
                self._consumer_tasks.pop(processor, None)
            task = None
        if task is None:
            if initial:
                # Started under a held lock: it never joins (and reports STOPPED with the operation).
                log.info(
                    "Processor %s stays out of its subscription: operation %s holds its lock",
                    processor,
                    self._consumers[processor].operation_id,
                )
            return True
        log.info("Processor %s stops: %s", processor, why or "consuming is paused")
        consumer = self._consumers[processor]
        consumer.request_stop()
        loop = asyncio.get_running_loop()
        began = loop.time() if arrived is None else arrived
        bound = self._timings.prepare_bound
        cancel_after = min(self._timings.prepare_cancel_after, bound)
        deadline = began + bound
        if consumer.handling:
            wait = began + cancel_after - loop.time()
            if wait > 0:
                await asyncio.wait({task}, timeout=wait)
            if not task.done():
                log.warning(
                    "Processor %s: the handler of the record in hand still runs after %s: cancelling it",
                    processor,
                    duration_text(cancel_after),
                )
                consumer.cancel_for_stop()
                task.cancel()
        else:
            task.cancel()
        left = deadline - loop.time()
        if left > 0 and not task.done():
            await asyncio.wait({task}, timeout=left)
        if not task.done():
            log.warning(
                "Processor %s did not stop within %s: a handler is still running (the reader is left behind, "
                "already told to stop)",
                processor,
                duration_text(bound),
            )
            return False
        if self._consumer_tasks.get(processor) is task:
            self._consumer_tasks.pop(processor, None)
        return True

    async def converge(self, processor: str, *, initial: bool = False) -> bool:
        """Reads one processor's control document again and applies it; whether its consumer is running afterwards (a
        failed read, a change here that overtook it, or a foreign lock that keeps it out answers false)."""
        before = self._versions[processor]
        try:
            document = await self._store.control.get(processor)
        except asyncio.CancelledError:
            raise
        except Exception:
            log.warning("could not read the processor control document of %s", processor)
            return False
        if self._versions[processor] != before:
            return False
        await self._apply(processor, document, initial=initial)
        return self._consumers[processor].running

    async def _remove_passed(self, processor: str, now: int) -> None:
        """Removes the replay ranges this instance's subscription consumed past from its control document."""
        consumer = self._consumers[processor]
        for replay_range in consumer.passed_ranges():
            try:
                removed = await self._store.control.remove_range(processor, replay_range, now)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                log.warning("could not remove the replay range of processor %s: %s", processor, error)
                continue
            if removed:
                log.info(
                    "Processor %s replayed segment %s of %s up to %s",
                    processor,
                    replay_range.segment,
                    replay_range.source,
                    replay_range.until,
                )
            consumer.set_replay(tuple(item for item in consumer.replay_ranges if item != replay_range))
