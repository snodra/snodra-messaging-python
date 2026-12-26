"""Hub notices (``ServerMessage.notice``): logged once per contract per stream session, counted, and handed to the
app's ``on_notice`` callback from a lane of its own, which outlives a failing callback and stops at the shutdown."""

from __future__ import annotations

import asyncio
import logging
import threading
import time
from datetime import UTC, datetime

import grpc
import pytest
from fakehub import FakeHub, FakeStream, ack, forward
from helpers import Placed, PlaceOrder, acknowledged, eventually, new_app, next_reply, start_app
from snodra import ConfigurationError, NoTelemetry, Notice, NoticeKind, _notice
from snodra._hubpb import hub_pb2

NOTICE_LOGGER = "snodra._connection"


class NoticeCounter(NoTelemetry):
    def __init__(self) -> None:
        self.counts: dict[tuple[str, str], int] = {}

    def notice_received(self, kind: str, type_: str) -> None:
        self.counts[kind, type_] = self.counts.get((kind, type_), 0) + 1


def notice_frame(
    kind: int,
    type_: str,
    payload_version: int = 1,
    message: str = "deprecated",
    *,
    response_version: int = 1,
    event: bool = False,
    retire_at_ms: int = 0,
) -> hub_pb2.ServerMessage:
    return hub_pb2.ServerMessage(
        notice=hub_pb2.Notice(
            kind=kind,  # type: ignore[arg-type]
            type=type_,
            payload_version=payload_version,
            response_version=response_version,
            event=event,
            message=message,
            retire_at_ms=retire_at_ms,
        )
    )


def warnings_about(caplog: pytest.LogCaptureFixture, contract: str) -> list[logging.LogRecord]:
    """The WARN notice lines naming contract."""
    return [
        r
        for r in caplog.records
        if r.name == NOTICE_LOGGER and r.levelno == logging.WARNING and f" notice for {contract}: " in r.getMessage()
    ]


async def test_notice_is_logged_counted_and_passed_to_callback(hub: FakeHub, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=NOTICE_LOGGER)
    counter = NoticeCounter()
    heard: list[Notice] = []
    await start_app(hub, telemetry=counter, on_notice=heard.append)
    s = await acknowledged(hub)
    await s.send(
        notice_frame(
            hub_pb2.NOTICE_KIND_DEPRECATED,
            "orders.PlaceOrder",
            1,
            "use orders.PlaceOrder v2",
            response_version=2,
            retire_at_ms=1_800_000_000_000,
        )
    )
    await eventually(lambda: len(heard) == 1)
    assert heard[0] == Notice(
        kind=NoticeKind.DEPRECATED,
        type="orders.PlaceOrder",
        payload_version=1,
        response_version=2,
        event=False,
        message="use orders.PlaceOrder v2",
        retire_at=datetime(2027, 1, 15, 8, 0, tzinfo=UTC),
        hub_id="hub-1",
    )
    assert heard[0].kind == "deprecated"
    assert counter.counts == {("deprecated", "orders.PlaceOrder"): 1}
    (line,) = warnings_about(caplog, "orders.PlaceOrder v1 (response v2)")
    assert line.getMessage() == (
        "Hub hub-1 sent a deprecated notice for orders.PlaceOrder v1 (response v2): use orders.PlaceOrder v2 "
        "(retires at 2027-01-15T08:00:00.000Z)"
    )

    # An event contract: no response version, no retirement date.
    await s.send(
        notice_frame(
            hub_pb2.NOTICE_KIND_INCOMPATIBLE, "orders.OrderPlaced", 3, "breaks BACKWARD", response_version=0, event=True
        )
    )
    await eventually(lambda: len(heard) == 2)
    assert heard[1].kind is NoticeKind.INCOMPATIBLE
    assert heard[1].event is True
    assert heard[1].response_version == 0
    assert heard[1].retire_at is None
    (line,) = warnings_about(caplog, "event orders.OrderPlaced v3")
    assert line.getMessage() == "Hub hub-1 sent an incompatible notice for event orders.OrderPlaced v3: breaks BACKWARD"
    assert counter.counts[("incompatible", "orders.OrderPlaced")] == 1


async def test_notice_logged_once_per_contract_per_session(hub: FakeHub, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=NOTICE_LOGGER)
    counter = NoticeCounter()
    heard: list[Notice] = []
    app = await start_app(hub, telemetry=counter, on_notice=heard.append)
    s = await acknowledged(hub)
    for _ in range(3):
        await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Find", 1))
    # Another payload version is another contract, another kind another key, and so is an event contract of the type.
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Find", 2))
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_INCOMPATIBLE, "orders.Find", 1, "breaks"))
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Find", 1, response_version=0, event=True))
    await eventually(lambda: len(heard) == 6)
    assert len(warnings_about(caplog, "orders.Find v1 (response v1)")) == 2  # deprecated, incompatible
    assert len(warnings_about(caplog, "orders.Find v2 (response v1)")) == 1
    assert len(warnings_about(caplog, "event orders.Find v1")) == 1
    assert counter.counts[("deprecated", "orders.Find")] == 5  # every notice is counted

    # A new stream session logs it again.
    await s.close(grpc.StatusCode.UNAVAILABLE, "restart")
    s = await acknowledged(hub)
    await app.ready(timeout=2.0)
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Find", 1))
    await eventually(lambda: len(heard) == 7)
    assert len(warnings_about(caplog, "orders.Find v1 (response v1)")) == 3


async def test_unknown_notice_kind_is_counted_as_unknown(hub: FakeHub, caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.WARNING, logger=NOTICE_LOGGER)
    counter = NoticeCounter()
    heard: list[Notice] = []
    app = await start_app(hub, telemetry=counter, on_notice=heard.append)
    s = await acknowledged(hub)
    # A kind a later hub added, none at all, and a negative one.
    for kind in (7, 0, -1):
        await s.send(notice_frame(kind, "orders.Later", 1, "something new"))
    await eventually(lambda: len(heard) == 3)
    assert {n.kind for n in heard} == {NoticeKind.UNKNOWN}
    assert counter.counts == {("unknown", "orders.Later"): 3}
    (line,) = warnings_about(caplog, "orders.Later v1 (response v1)")
    assert line.getMessage().startswith("Hub hub-1 sent an unknown notice for ")
    # Never a closed stream.
    await hub.no_stream_within(0.2)
    assert app.hub_ids() == ["hub-1"]


async def test_notice_callback_failure_does_not_break_the_stream(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING)
    heard: list[Notice] = []

    def callback(n: Notice) -> None:
        heard.append(n)
        if n.type != "orders.Third":
            raise RuntimeError(f"callback broke on {n.type}")

    app = new_app(hub, on_notice=callback)

    @app.command_handler
    async def place(command: PlaceOrder) -> Placed:
        return Placed(command.order_id, 1)

    await app.start()
    s = await acknowledged(hub)
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.First"))
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Second"))

    def failures() -> list[logging.LogRecord]:
        return [r for r in caplog.records if "hub notice callback failed" in r.getMessage()]

    await eventually(lambda: len(failures()) == 2)  # the callback appends before it raises
    assert [n.type for n in heard] == ["orders.First", "orders.Second"]
    for r in failures():
        assert r.levelno == logging.WARNING
        assert r.exc_info is not None
        assert str(r.exc_info[1]).startswith("callback broke on orders.")
    # The stream still serves requests.
    payload = b'{"orderId":"o-1","lines":[]}'
    await s.send(forward(hub_pb2.Request(id="r-1", kind=hub_pb2.COMMAND, type="orders.PlaceOrder", payload=payload)))
    assert (await next_reply(s)).request_id == "r-1"
    # And later notices still reach the callback.
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Third"))
    await eventually(lambda: len(heard) == 3)
    await hub.no_stream_within(0.1)


async def test_notice_with_out_of_range_retire_at_keeps_the_stream(hub: FakeHub) -> None:
    heard: list[Notice] = []
    app = new_app(hub, on_notice=heard.append)

    @app.command_handler
    async def place(command: PlaceOrder) -> Placed:
        return Placed(command.order_id, 1)

    await app.start()
    s = await acknowledged(hub)
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Far", retire_at_ms=2**63 - 1))
    await eventually(lambda: len(heard) == 1)
    assert heard[0].type == "orders.Far"
    assert heard[0].retire_at is None  # past year 9999: no date the library can hold
    payload = b'{"orderId":"o-1","lines":[]}'
    await s.send(forward(hub_pb2.Request(id="r-1", kind=hub_pb2.COMMAND, type="orders.PlaceOrder", payload=payload)))
    assert (await next_reply(s)).request_id == "r-1"
    await hub.no_stream_within(0.2)  # one stream: the notice did not end it
    assert app.hub_ids() == ["hub-1"]


async def test_a_notice_before_the_register_ack_is_handled_the_same_way(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=NOTICE_LOGGER)
    counter = NoticeCounter()
    heard: list[Notice] = []
    app = await start_app(hub, telemetry=counter, on_notice=heard.append)
    s: FakeStream = await hub.next_stream()
    await s.recv_register()
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Early", 1, "early"))
    await eventually(lambda: len(heard) == 1)
    assert heard[0].hub_id == hub.address  # the address stands for the hub before its ack
    assert app.hub_ids() == []
    (line,) = warnings_about(caplog, "orders.Early v1 (response v1)")
    assert line.getMessage().startswith(f"Hub {hub.address} sent a deprecated notice")
    assert counter.counts == {("deprecated", "orders.Early"): 1}
    await s.ack(ack("hub-1"))
    await app.ready(timeout=1.0)


async def test_a_notice_without_a_callback_is_logged_and_counted(
    hub: FakeHub, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.WARNING, logger=NOTICE_LOGGER)
    counter = NoticeCounter()
    await start_app(hub, telemetry=counter)
    s = await acknowledged(hub)
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Quiet"))
    await eventually(lambda: counter.counts.get(("deprecated", "orders.Quiet")) == 1)
    assert len(warnings_about(caplog, "orders.Quiet v1 (response v1)")) == 1


def test_on_notice_needs_a_plain_function(hub: FakeHub) -> None:
    async def coroutine_callback(n: Notice) -> None:
        pass

    with pytest.raises(ConfigurationError, match="on_notice"):
        new_app(hub, on_notice=coroutine_callback)  # type: ignore[arg-type]
    with pytest.raises(ConfigurationError, match="on_notice"):
        new_app(hub, on_notice="not callable")  # type: ignore[arg-type]

    class AsyncCallable:
        async def __call__(self, n: Notice) -> None:
            pass

    with pytest.raises(ConfigurationError, match="on_notice"):
        new_app(hub, on_notice=AsyncCallable())  # type: ignore[arg-type]

    class PlainCallable:
        def __call__(self, n: Notice) -> None:
            pass

    new_app(hub, on_notice=PlainCallable())  # a plain callable object is accepted


# The lane at shutdown.


def queued(type_: str) -> Notice:
    return Notice(NoticeKind.DEPRECATED, type_, 1, 1, False, "old", None, "hub-1")


async def test_shutdown_delivers_the_queued_notices_within_the_bound() -> None:
    delivered: list[str] = []
    lane = _notice.NoticeLane(lambda n: delivered.append(n.type))
    for i in range(5):
        lane.received(queued(f"t.N{i}"))
    await lane.close(_notice.NOTICE_DRAIN_TIMEOUT)
    assert delivered == [f"t.N{i}" for i in range(5)]
    # Nothing is queued after close.
    lane.received(queued("t.Late"))
    await asyncio.sleep(0.05)
    assert delivered == [f"t.N{i}" for i in range(5)]
    # Without a notice the close returns at once.
    started = time.monotonic()
    await _notice.NoticeLane(lambda n: None).close(_notice.NOTICE_DRAIN_TIMEOUT)
    assert time.monotonic() - started < 0.05


async def test_shutdown_drops_the_notices_left_past_the_bound(caplog: pytest.LogCaptureFixture) -> None:
    caplog.set_level(logging.DEBUG, logger="snodra._notice")
    started: list[str] = []
    entered = threading.Event()
    release = threading.Event()

    def stuck(n: Notice) -> None:
        started.append(n.type)
        entered.set()
        release.wait(10)  # the first callback blocks until the test releases it, after close returned

    lane = _notice.NoticeLane(stuck)
    for i in range(10):
        lane.received(queued(f"t.N{i}"))
    assert await asyncio.to_thread(entered.wait, 5)
    try:
        await lane.close(0.05)  # the bound runs out with the first callback still running
        assert started == ["t.N0"]
    finally:
        release.set()
    # The running callback was not interrupted; no other starts after close returned.
    await eventually(lambda: not [t for t in threading.enumerate() if t.name == "snodra:notices"], within=5.0)
    assert started == ["t.N0"]
    (line,) = [r for r in caplog.records if "dropped" in r.getMessage()]
    assert line.levelno == logging.DEBUG
    assert "9 hub notice(s) dropped (1 callback running" in line.getMessage()


async def test_app_shutdown_stops_the_notice_lane(hub: FakeHub) -> None:
    calls: list[str] = []
    app = await start_app(hub, on_notice=lambda n: calls.append(n.type))
    s = await acknowledged(hub)
    await s.send(notice_frame(hub_pb2.NOTICE_KIND_DEPRECATED, "orders.Before"))
    await eventually(lambda: calls == ["orders.Before"])
    await app.shutdown(timeout=2.0)
    assert not [t for t in threading.enumerate() if t.name == "snodra:notices"], "the lane's thread returned"


def test_retire_at_past_year_9999_is_no_date() -> None:
    def at(ms: int) -> datetime | None:
        return _notice.notice_of(hub_pb2.Notice(retire_at_ms=ms), "hub-1").retire_at

    assert at(253_402_300_800_000) is None
    assert at(2**63 - 1) is None
    assert at(0) is None
    assert at(-5) is None
    assert at(253_402_300_799_999) == datetime(9999, 12, 31, 23, 59, 59, 999_000, tzinfo=UTC)
