"""The saga test fixture: the real saga stage driven in memory, one chain per test."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import pytest
from snodra import (
    FailureReason,
    SagaCommandFailed,
    SagaContext,
    SagaError,
    message_type,
    saga_command_failed,
    saga_deadline,
    saga_event,
    saga_start,
)
from snodra.testing import SagaFixture

DEFAULT = datetime(2026, 1, 1, tzinfo=UTC)


@message_type("fixture.OrderPlaced")
@dataclass(frozen=True)
class OrderPlaced:
    order_id: str


@message_type("fixture.RequestCharge")
@dataclass(frozen=True)
class RequestCharge:
    order_id: str


@message_type("fixture.OrderAccepted")
@dataclass(frozen=True)
class OrderAccepted:
    order_id: str


@message_type("fixture.PaymentSettled")
@dataclass(frozen=True)
class PaymentSettled:
    ref: str


@message_type("fixture.NoticeSeen")
@dataclass(frozen=True)
class NoticeSeen:
    correlation_id: str


@message_type("fixture.NoticeKey")
@dataclass(frozen=True)
class NoticeKey:
    idempotency_key: str


@message_type("fixture.Tick")
@dataclass(frozen=True)
class Tick:
    number: int


class PaymentSaga:
    order_id: str = ""
    ref: str = ""

    @saga_start("order_id")
    async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
        self.order_id = event.order_id
        self.ref = f"pay-{event.order_id}"
        ctx.associate_with("ref", self.ref)
        ctx.send(RequestCharge(event.order_id), routing_key=event.order_id)
        ctx.publish(OrderAccepted(event.order_id), key=event.order_id)
        ctx.schedule(timedelta(minutes=15), "charge-timeout")

    @saga_event("ref", end=True)
    async def settled(self, event: PaymentSettled, ctx: SagaContext) -> None:
        self.ref = event.ref

    @saga_deadline("charge-timeout", end=True)
    async def timed_out(self, ctx: SagaContext) -> None:
        pass

    @saga_command_failed
    async def failed(self, event: SagaCommandFailed, ctx: SagaContext) -> None:
        ctx.publish(NoticeSeen(ctx.correlation_id))
        ctx.publish(NoticeKey(event.idempotency_key.rsplit(":", 1)[-1]))
        ctx.end()


class HeaderSaga:
    order_id: str = ""
    ref: str = ""

    @saga_start("order_id")
    async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
        self.order_id = event.order_id
        self.ref = f"pay-{event.order_id}"
        ctx.associate_with("ref", self.ref)

    @saga_event("ref", header="payment-ref", end=True)
    async def settled(self, event: PaymentSettled, ctx: SagaContext) -> None:
        self.ref = event.ref


class ReminderSaga:
    ticks: int = 0

    @saga_start("order_id")
    async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
        ctx.schedule(300, "poll")

    @saga_deadline("poll")
    async def poll(self, ctx: SagaContext) -> None:
        self.ticks += 1
        ctx.send(Tick(self.ticks))
        if self.ticks < 2:
            ctx.schedule(300, "poll")


class BrokenEventSaga:
    @saga_start("order_id")
    async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
        raise RuntimeError("boom")


class BrokenDeadlineSaga:
    @saga_start("order_id")
    async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
        ctx.schedule(60, "boom")

    @saga_deadline("boom")
    async def boom(self, ctx: SagaContext) -> None:
        raise RuntimeError("deadline boom")


async def test_a_start_event_starts_one_saga_and_sends_its_command() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"), headers={"correlationId": "c-1"})
    fixture.expect_active_sagas(1)
    fixture.expect_association("ref", "pay-o-1")
    fixture.expect_dispatched_commands(RequestCharge("o-1"))
    fixture.expect_published_events(OrderAccepted("o-1"))
    fixture.expect_scheduled_deadline("charge-timeout", DEFAULT + timedelta(minutes=15))


async def test_given_events_are_not_part_of_the_expectations_and_expectations_follow_any_step() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.given_events(OrderPlaced("o-1"))
    fixture.expect_active_sagas(1).expect_dispatched_commands()

    await fixture.when_event(OrderPlaced("o-2"))
    fixture.expect_dispatched_commands(RequestCharge("o-2"))

    # Every when since the last given counts, and a given resets what the dispatch expectations see.
    await fixture.when_event(OrderPlaced("o-3"))
    fixture.expect_dispatched_commands(RequestCharge("o-2"), RequestCharge("o-3"))
    fixture.given_current_time(DEFAULT + timedelta(hours=1))
    fixture.expect_dispatched_commands().expect_active_sagas(3)


async def test_a_header_association_finds_the_saga() -> None:
    fixture = SagaFixture(HeaderSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    await fixture.when_event(PaymentSettled("pay-o-1"), headers={"payment-ref": "pay-o-1"})
    fixture.expect_saga_ended()


async def test_a_command_failure_reaches_its_handler_with_the_commands_correlation() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"), headers={"correlationId": "c-1"})
    await fixture.when_command_failed(RequestCharge("o-1"), FailureReason.NO_HANDLER, "nobody")
    fixture.expect_published_events(OrderAccepted("o-1"), NoticeSeen("c-1"), NoticeKey("0"))
    fixture.expect_saga_ended()


async def test_a_command_the_saga_never_sent_cannot_have_failed() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    with pytest.raises(SagaError, match=r"no saga sent fixture\.RequestCharge"):
        await fixture.when_command_failed(RequestCharge("o-9"), FailureReason.NO_HANDLER)


async def test_elapsed_time_fires_due_deadlines_in_order() -> None:
    fixture = SagaFixture(ReminderSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    await fixture.when_time_elapses(timedelta(minutes=12))
    fixture.expect_dispatched_commands(Tick(1), Tick(2)).expect_no_scheduled_deadlines()


async def test_the_time_cannot_elapse_backwards() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    with pytest.raises(ValueError, match="Time cannot elapse backwards"):
        await fixture.when_time_elapses(timedelta(seconds=-1))


async def test_a_deadline_that_keeps_rescheduling_itself_fails_the_step(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("snodra.testing.saga._MAX_DEADLINES_PER_STEP", 3)

    class ForeverSaga:
        @saga_start("order_id")
        async def placed(self, event: OrderPlaced, ctx: SagaContext) -> None:
            ctx.schedule(1, "poll")

        @saga_deadline("poll")
        async def poll(self, ctx: SagaContext) -> None:
            ctx.schedule(1, "poll")

    fixture = SagaFixture(ForeverSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    with pytest.raises(AssertionError, match="keeps rescheduling itself"):
        await fixture.when_time_elapses(timedelta(minutes=1))


async def test_an_ended_saga_is_expected() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    with pytest.raises(AssertionError, match="expected the saga to have ended"):
        fixture.expect_saga_ended()
    await fixture.when_time_elapses(timedelta(minutes=15))
    fixture.expect_saga_ended().expect_no_scheduled_deadlines()


async def test_a_failing_event_handler_fails_the_step_with_its_error() -> None:
    fixture = SagaFixture(BrokenEventSaga)
    with pytest.raises(SagaError, match="boom"):
        await fixture.when_event(OrderPlaced("o-1"))


async def test_a_failing_deadline_handler_fails_the_step_with_its_error() -> None:
    fixture = SagaFixture(BrokenDeadlineSaga)
    await fixture.when_event(OrderPlaced("o-1"))
    with pytest.raises(RuntimeError, match="deadline boom"):
        await fixture.when_time_elapses(timedelta(minutes=1))


async def test_a_mismatch_names_what_was_expected_and_what_was_found() -> None:
    fixture = SagaFixture(PaymentSaga)
    await fixture.when_event(OrderPlaced("o-1"))

    with pytest.raises(AssertionError, match="expected 2 active sagas but found 1"):
        fixture.expect_active_sagas(2)
    with pytest.raises(AssertionError, match="expected a live saga associated with ref=pay-o-2"):
        fixture.expect_association("ref", "pay-o-2")
    with pytest.raises(AssertionError, match=r"expected commands \[fixture\.RequestCharge"):
        fixture.expect_dispatched_commands(RequestCharge("o-2"))
    with pytest.raises(AssertionError, match="expected a deadline 'other'"):
        fixture.expect_scheduled_deadline("other", DEFAULT + timedelta(minutes=1))
    await fixture.when_event(OrderPlaced("o-2"))
    with pytest.raises(AssertionError, match="expected no scheduled deadlines but found"):
        fixture.expect_no_scheduled_deadlines()
    with pytest.raises(AssertionError, match="expected no commands but found"):
        fixture.expect_dispatched_commands()
