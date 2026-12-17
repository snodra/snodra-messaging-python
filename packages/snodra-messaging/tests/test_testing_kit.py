"""The event-store conformance kit: the nine checks on the memory store, its list and its imports."""

from __future__ import annotations

import ast
import asyncio
import sys
from collections.abc import Sequence
from dataclasses import replace
from pathlib import Path

import pytest
from snodra._eventstore import (
    FIRST_ASSIGNMENT_WITHIN,
    Assigned,
    Capability,
    Earliest,
    EventStoreAdmin,
    EventStoreSubscription,
    OutgoingEvent,
    ProcessedMarker,
    Rejected,
    ReplayRange,
    ResetTarget,
    SegmentStatus,
    SubscriptionEvent,
    SubscriptionSpec,
    Unsupported,
)
from snodra._eventstore_memory import MemoryEventStore
from snodra.testing import (
    EVENT_STORE_CHECKS,
    EVENT_STORE_L3_CHECKS,
    Check,
    EventStoreKit,
    replay_from_earliest_redelivers_history,
    run_event_store_conformance,
)

KIT = Path(__file__).resolve().parents[1] / "src" / "snodra" / "testing"

# The Rust kit's ids are authoritative: this literal copies the nine level-2 event-store checks, in order, from
# `src/event_store/conformance.rs`. A missing, renamed or reordered check here fails the test.
RUST_EVENT_STORE_CHECKS = (
    "headers_round_trip",
    "same_key_arrives_in_publish_order",
    "every_processor_gets_every_event",
    "instances_share_a_processor",
    "a_joining_instance_announces_its_first_assignment",
    "an_instance_left_without_segments_closes_its_change",
    "unacked_delivery_is_redelivered",
    "redelivered_after_commit_is_skipped",
    "paused_subscription_receives_nothing_and_resumes_in_place",
)

RUST_EVENT_STORE_L3_CHECKS = (
    "replay_from_earliest_redelivers_history",
    "admin_without_replay_is_unsupported",
    "lag_counts_unacked",
    "lag_unknown_without_capability",
    "dead_letter_source_receives",
    "no_browser_without_capability",
)


class Processed:
    """A minimal processed-events port: a record wins once."""

    def __init__(self) -> None:
        self._ids: set[str] = set()

    async def record(self, marker: ProcessedMarker) -> bool:
        if marker.id in self._ids:
            return False
        self._ids.add(marker.id)
        return True


class MarkerStoreStub:
    """A minimal message store: only what the at-least-once check records through."""

    def __init__(self) -> None:
        self.processed = Processed()


def memory_kit(store: MemoryEventStore) -> EventStoreKit:
    return EventStoreKit("conformance.events", lambda: store, MarkerStoreStub())


@pytest.mark.parametrize(
    "check",
    [pytest.param(check, id=check.__name__) for check in EVENT_STORE_CHECKS],
)
async def test_each_check_passes_on_the_memory_store(check: Check) -> None:
    await check(memory_kit(MemoryEventStore()))


async def test_the_runner_runs_every_check_in_order() -> None:
    store = MemoryEventStore()
    await run_event_store_conformance("conformance.events", lambda: store, MarkerStoreStub())


class BrokenMemoryEventStore(MemoryEventStore):
    """A store that refuses every publish, for the runner's failure naming."""

    async def publish(self, event: OutgoingEvent) -> None:
        raise Rejected("broken for the test")


async def test_the_runner_names_a_failing_check_and_the_store() -> None:
    store = BrokenMemoryEventStore()
    with pytest.raises(AssertionError, match=r"headers_round_trip.*memory"):
        await run_event_store_conformance("conformance.events", lambda: store, MarkerStoreStub())


@pytest.mark.repo
def test_the_checked_in_check_list_is_the_reference_list() -> None:
    listed = (KIT / "checks.txt").read_text(encoding="utf-8").splitlines()
    assert listed == list(RUST_EVENT_STORE_CHECKS + RUST_EVENT_STORE_L3_CHECKS)
    assert [check.__name__ for check in EVENT_STORE_CHECKS] == list(RUST_EVENT_STORE_CHECKS)
    assert [check.__name__ for check in EVENT_STORE_L3_CHECKS] == list(RUST_EVENT_STORE_L3_CHECKS)
    assert len(EVENT_STORE_CHECKS) == 9
    assert len(EVENT_STORE_L3_CHECKS) == 6


def _imported_roots(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"))
    roots: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            roots.update(alias.name.split(".")[0] for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.level == 0 and node.module is not None:
            roots.add(node.module.split(".")[0])
    return roots


@pytest.mark.repo
def test_snodra_testing_imports_only_the_standard_library_and_snodra() -> None:
    allowed = set(sys.stdlib_module_names) | {"snodra"}
    # The in-process hub is a real gRPC server on loopback, so it needs the transport the core already depends on; the
    # checks and the stores, which a third party runs on its own, keep to the standard library and snodra.
    per_file = {"hub.py": {"grpc"}}
    paths = sorted(KIT.glob("*.py"))
    assert paths
    for path in paths:
        roots = _imported_roots(path)
        extra = allowed | per_file.get(path.name, set())
        assert roots <= extra, f"{path.name}: {sorted(roots - extra)}"
        assert "pytest" not in roots, f"{path.name}: the kit imports no test framework"


async def test_a_new_subscription_announces_its_first_assignment_within_ten_seconds() -> None:
    assert FIRST_ASSIGNMENT_WITHIN == 10.0
    store = MemoryEventStore()
    subscription = await store.subscribe(SubscriptionSpec("conformance.first", "conformance.events"))
    try:
        first = await asyncio.wait_for(subscription.next(), FIRST_ASSIGNMENT_WITHIN)
        assert isinstance(first, Assigned)
        assert first.segments == ("0", "1", "2", "3")
    finally:
        await subscription.close()


async def test_an_instance_that_holds_no_segment_announces_an_empty_assignment() -> None:
    store = MemoryEventStore(segments=2)
    spec = SubscriptionSpec("conformance.shared", "conformance.events")
    subscriptions = [await store.subscribe(spec) for _ in range(3)]
    try:
        firsts = [
            await asyncio.wait_for(subscription.next(), FIRST_ASSIGNMENT_WITHIN) for subscription in subscriptions
        ]
        assert all(isinstance(first, Assigned) for first in firsts)
        assert firsts == [Assigned(("0",)), Assigned(("1",)), Assigned(())]
    finally:
        for subscription in subscriptions:
            await subscription.close()


class _DelegatingSubscription:
    """One subscription of a wrapper store, every call passed to the inner one."""

    def __init__(self, inner: EventStoreSubscription) -> None:
        self._inner = inner

    async def next(self) -> SubscriptionEvent:
        return await self._inner.next()

    async def ack(self, segment: str, position: str) -> None:
        await self._inner.ack(segment, position)

    async def redeliver(self, segment: str, position: str) -> None:
        await self._inner.redeliver(segment, position)

    def pause(self) -> None:
        self._inner.pause()

    def resume(self) -> None:
        self._inner.resume()

    def segments(self) -> list[SegmentStatus]:
        return self._inner.segments()

    def take_error(self) -> str | None:
        return self._inner.take_error()

    async def close(self) -> None:
        await self._inner.close()


class _NoLagSubscription(_DelegatingSubscription):
    def segments(self) -> list[SegmentStatus]:
        return [replace(status, lag=None) for status in super().segments()]


class _CapabilityStore:
    """The memory store with some capabilities hidden, for the absent-capability checks."""

    def __init__(self, inner: MemoryEventStore, capabilities: frozenset[Capability], name: str) -> None:
        self._inner = inner
        self.capabilities = capabilities
        self.name = name

    def supports(self, capability: Capability) -> bool:
        return capability in self.capabilities

    async def publish(self, event: OutgoingEvent) -> None:
        await self._inner.publish(event)

    async def subscribe(self, spec: SubscriptionSpec) -> EventStoreSubscription:
        subscription = await self._inner.subscribe(spec)
        if Capability.LAG in self.capabilities:
            return subscription
        return _NoLagSubscription(subscription)

    def admin(self, spec: SubscriptionSpec) -> EventStoreAdmin:
        if Capability.REPLAY not in self.capabilities:
            raise Unsupported(Capability.REPLAY)
        return self._inner.admin(spec)

    def compare(self, a: str, b: str) -> int:
        return self._inner.compare(a, b)


async def test_level_three_runs_the_l2_and_l3_checks_on_the_memory_store() -> None:
    store = MemoryEventStore()
    await run_event_store_conformance("conformance.events", lambda: store, MarkerStoreStub(), level=3)


async def test_the_runner_refuses_a_level_it_does_not_know() -> None:
    store = MemoryEventStore()
    with pytest.raises(ValueError, match="level 2 or 3"):
        await run_event_store_conformance("conformance.events", lambda: store, MarkerStoreStub(), level=4)


class _WrongSegmentAdmin:
    """A reset side whose earliest plan names the wrong segment (a broken store for the kit's own test)."""

    def __init__(self, inner: EventStoreAdmin) -> None:
        self._inner = inner
        self.calls = 0

    async def plan(self, target: ResetTarget) -> list[ReplayRange]:
        ranges = await self._inner.plan(target)
        if isinstance(target, Earliest):
            self.calls += 1
            if self.calls >= 2 and ranges:
                return [replace(replay, segment="conformance-wrong-segment") for replay in ranges]
        return ranges

    async def members(self) -> list[str]:
        return await self._inner.members()

    async def apply(self, ranges: Sequence[ReplayRange]) -> None:
        await self._inner.apply(ranges)


class _WrongSegmentStore:
    def __init__(self, inner: MemoryEventStore) -> None:
        self._inner = inner

    @property
    def name(self) -> str:
        return "wrong-segment"

    @property
    def capabilities(self) -> frozenset[Capability]:
        return self._inner.capabilities

    def supports(self, capability: Capability) -> bool:
        return self._inner.supports(capability)

    async def publish(self, event: OutgoingEvent) -> None:
        await self._inner.publish(event)

    async def subscribe(self, spec: SubscriptionSpec) -> EventStoreSubscription:
        return await self._inner.subscribe(spec)

    def admin(self, spec: SubscriptionSpec) -> EventStoreAdmin:
        return _WrongSegmentAdmin(self._inner.admin(spec))

    def compare(self, a: str, b: str) -> int:
        return self._inner.compare(a, b)


async def test_the_replay_check_fails_on_a_plan_of_the_wrong_segment() -> None:
    inner = MemoryEventStore()
    store = _WrongSegmentStore(inner)
    with pytest.raises(AssertionError, match="earliest replays"):
        await replay_from_earliest_redelivers_history(
            EventStoreKit("conformance.events", lambda: store, MarkerStoreStub())
        )


@pytest.mark.parametrize(
    "check",
    [
        pytest.param(check, id=check.__name__)
        for check in EVENT_STORE_L3_CHECKS
        if check.__name__ in ("replay_from_earliest_redelivers_history", "lag_counts_unacked")
    ],
)
async def test_the_l3_checks_the_memory_store_declares_pass(check: Check) -> None:
    await check(memory_kit(MemoryEventStore()))


async def test_a_store_declaring_browse_skips_the_browser_difference() -> None:
    from snodra.testing.eventstore import _l3_checks

    store = MemoryEventStore()
    assert store.supports(Capability.BROWSE)
    assert "no_browser_without_capability" not in {check.__name__ for check in _l3_checks(store)}
    inner = MemoryEventStore()
    without = _CapabilityStore(inner, frozenset({Capability.REPLAY, Capability.LAG}), "no-browse")
    assert "no_browser_without_capability" in {check.__name__ for check in _l3_checks(without)}
    from snodra.testing import no_browser_without_capability

    await no_browser_without_capability(EventStoreKit("conformance.events", lambda: without, MarkerStoreStub()))
    with pytest.raises(AssertionError, match="skipped"):
        await no_browser_without_capability(memory_kit(store))


async def test_admin_without_replay_is_unsupported_on_a_store_that_hides_it() -> None:
    inner = MemoryEventStore()
    store = _CapabilityStore(inner, frozenset({Capability.LAG}), "no-replay")
    from snodra.testing import admin_without_replay_is_unsupported

    await admin_without_replay_is_unsupported(EventStoreKit("conformance.events", lambda: store, MarkerStoreStub()))


async def test_lag_unknown_without_capability_on_a_store_that_hides_it() -> None:
    inner = MemoryEventStore()
    store = _CapabilityStore(inner, frozenset({Capability.REPLAY}), "no-lag")
    from snodra.testing import lag_unknown_without_capability

    await lag_unknown_without_capability(EventStoreKit("conformance.events", lambda: store, MarkerStoreStub()))


async def test_dead_letter_source_receives_on_a_store_that_declares_it() -> None:
    inner = MemoryEventStore()
    store = _CapabilityStore(inner, frozenset({Capability.NATIVE_DEAD_LETTER}), "native-dead-letter")
    from snodra.testing import dead_letter_source_receives

    await dead_letter_source_receives(EventStoreKit("conformance.events", lambda: store, MarkerStoreStub()))
