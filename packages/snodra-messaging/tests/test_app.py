"""The App's lifecycle: start, ready, run, shutdown."""

import asyncio
import logging
import signal
import time
from dataclasses import dataclass
from pathlib import Path

import grpc
import pytest
from certs import make_ca
from fakehub import FakeHub, FakeStream, ack, forward
from helpers import (
    GetOrder,
    GetStock,
    ListOrders,
    Placed,
    PlaceOrder,
    Stock,
    TokenAnswer,
    TokenEndpoint,
    WatchInitial,
    WatchOrders,
    WatchUpdate,
    acknowledged,
    assert_no_library_tasks,
    eventually,
    new_app,
    start_app,
    within,
)
from snodra import (
    AccessToken,
    App,
    AuthStatus,
    ClientCertificate,
    ClientCredentials,
    ConfigurationError,
    ErrorCode,
    Failed,
    HubError,
    MemoryEventStore,
    MemoryStore,
    NeverSent,
    RegistrationRejected,
    SagaContext,
    Settings,
    Token,
    TokenFile,
    _connection,
    _tls,
    message_type,
    saga_start,
)
from snodra._hubpb import hub_pb2
from snodra.testing import InMemory


def _kind(m: hub_pb2.ClientMessage) -> str:
    return m.WhichOneof("message") or "empty"


async def _acknowledged(app: App, hub: FakeHub) -> FakeStream:
    s = await hub.next_stream()
    assert _kind(await s.recv()) == "register"
    assert _kind(await s.recv()) == "heartbeat"
    await s.ack(ack("hub-1"))
    await app.ready(1.0)
    return s


def _empty(r: hub_pb2.Register) -> bool:
    return not (r.command_types or r.query_types or r.shared_query_types or r.subscription_query_types)


async def test_shutdown_leaves_the_hub_in_order(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await _acknowledged(app, hub)
    leaving = asyncio.create_task(app.shutdown())
    first = await s.recv_register()  # statuses may go out until the shutdown begins; heartbeats are skipped too
    assert (first.service_name, first.instance_id) == ("orders-service", "i-1")
    assert _empty(first)
    assert _kind(await s.recv()) == "heartbeat"
    await s.ack(ack("hub-1"))  # the hub acks every accepted Register
    await s.half_closed(within=1.0)
    await asyncio.wait_for(leaving, 1.0)
    assert_no_library_tasks()


async def test_shutdown_does_not_wait_on_the_empty_registers_ack(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await _acknowledged(app, hub)
    started = time.monotonic()
    leaving = asyncio.create_task(app.shutdown())
    assert _empty(await s.recv_register())  # never acknowledged
    assert app.hub_ids() == ["hub-1"]  # still registered meanwhile
    await s.half_closed(within=1.0)
    await asyncio.wait_for(leaving, 1.0)
    within(time.monotonic() - started, 0.0, 0.1 + 0.2 + 0.15)
    again = time.monotonic()
    await app.shutdown()  # a second call returns at once
    assert time.monotonic() - again < 0.05


async def test_shutdown_without_a_hub_returns_at_once(hub: FakeHub) -> None:
    app = await start_app(hub)
    await hub.next_stream()
    await hub.down()
    started = time.monotonic()
    await app.shutdown()
    assert time.monotonic() - started < 0.35
    assert_no_library_tasks()


async def test_shutdown_returns_by_its_timeout(hub: FakeHub) -> None:
    # A hub that neither acks the empty Register nor ends the stream after the half-close.
    app = await start_app(hub)
    s = await _acknowledged(app, hub)
    started = time.monotonic()
    leaving = asyncio.create_task(app.shutdown(timeout=0.05))
    await s.recv_register()
    await asyncio.wait_for(leaving, 1.0)
    within(time.monotonic() - started, 0.0, 0.05 + 0.1)
    assert_no_library_tasks()


async def test_shutdown_before_start(hub: FakeHub) -> None:
    app = new_app(hub)
    await app.shutdown()
    await app.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        await app.start()
    await hub.no_stream_within(0.1)


async def test_start_twice_is_refused(hub: FakeHub) -> None:
    app = await start_app(hub)
    with pytest.raises(RuntimeError, match="already started"):
        await app.start()


async def test_shutdown_during_start(hub: FakeHub) -> None:
    app = new_app(hub)
    started, stopped = await asyncio.gather(app.start(), app.shutdown(), return_exceptions=True)
    assert started is None
    assert stopped is None
    assert_no_library_tasks()


async def test_run_returns_on_cancellation(hub: FakeHub) -> None:
    app = new_app(hub)
    running = asyncio.create_task(app.run())
    s = await _acknowledged(app, hub)
    running.cancel()
    assert _empty(await s.recv_register())
    await s.ack(ack("hub-1"))
    await s.half_closed(within=1.0)
    with pytest.raises(asyncio.CancelledError):
        await running
    assert_no_library_tasks()


async def test_run_returns_when_the_app_is_shut_down(hub: FakeHub) -> None:
    app = new_app(hub)
    running = asyncio.create_task(app.run())
    await _acknowledged(app, hub)
    await app.shutdown()
    await asyncio.wait_for(running, 1.0)
    assert_no_library_tasks()


async def test_the_app_is_an_async_context_manager(hub: FakeHub) -> None:
    app = new_app(hub)
    async with app as entered:
        assert entered is app
        s = await _acknowledged(app, hub)
        assert app.hub_ids() == ["hub-1"]
    await s.half_closed(within=1.0)
    assert_no_library_tasks()


async def test_ready_times_out(hub: FakeHub) -> None:
    app = await start_app(hub)
    started = time.monotonic()
    with pytest.raises(TimeoutError):
        await app.ready(0.05)
    within(time.monotonic() - started, 0.045, 0.5)


async def test_ready_after_the_ack_returns_at_once(hub: FakeHub) -> None:
    app = await start_app(hub)
    await _acknowledged(app, hub)
    await app.ready(0)


async def test_instance_id_and_no_rejection_at_first(hub: FakeHub) -> None:
    app = new_app(hub, instance_id="i-42")
    assert app.instance_id == "i-42"
    assert app.rejection is None
    assert app.hub_ids() == []
    assert (
        App(Settings(service_name="orders-service")).instance_id
        != App(Settings(service_name="orders-service")).instance_id
    )


async def test_a_stream_closed_during_shutdown_is_not_reopened(hub: FakeHub) -> None:
    app = await start_app(hub)
    s = await _acknowledged(app, hub)
    leaving = asyncio.create_task(app.shutdown())
    await s.recv_register()
    await s.close(grpc.StatusCode.UNAVAILABLE, "restart")
    await asyncio.wait_for(leaving, 1.0)
    await hub.no_stream_within(0.15)


class _SlowChannel:
    """A channel whose close takes 0.5 s (longer than the scaled close wait): a cancellation lands in the middle of a
    stream's clean-up."""

    def __init__(self, channel: grpc.aio.Channel) -> None:
        self._channel = channel
        self.closing = asyncio.Event()
        self.closed = False

    def __getattr__(self, name: str) -> object:
        return getattr(self._channel, name)

    async def close(self, grace: float | None = None) -> None:
        self.closing.set()
        await asyncio.sleep(0.5)
        await self._channel.close(grace)
        self.closed = True


@pytest.fixture
def channels(monkeypatch: pytest.MonkeyPatch) -> list[_SlowChannel]:
    made: list[_SlowChannel] = []
    real = grpc.aio.insecure_channel

    def insecure_channel(target: str, options: object = None) -> _SlowChannel:
        c = _SlowChannel(real(target, options=options))  # type: ignore[arg-type]
        made.append(c)
        return c

    monkeypatch.setattr(grpc.aio, "insecure_channel", insecure_channel)
    return made


async def test_shutdown_during_a_streams_clean_up_finishes_it(hub: FakeHub, channels: list[_SlowChannel]) -> None:
    # The stream ends and its clean-up is closing the channel when shutdown cancels the connection.
    app = await start_app(hub)
    s = await _acknowledged(app, hub)
    await s.close(grpc.StatusCode.UNAVAILABLE, "restart")
    await asyncio.wait_for(channels[0].closing.wait(), 1.0)
    await asyncio.wait_for(app.shutdown(), 2.0)
    assert all(c.closed for c in channels)
    assert app.hub_ids() == []
    assert_no_library_tasks()


async def test_a_second_cancellation_during_shutdown_leaves_nothing_running(
    hub: FakeHub, channels: list[_SlowChannel]
) -> None:
    app = new_app(hub)
    running = asyncio.create_task(app.run())
    s = await _acknowledged(app, hub)
    running.cancel()  # run() shuts down: the empty Register, then the half-close
    assert _empty(await s.recv_register())
    await s.ack(ack("hub-1"))
    await s.half_closed(within=1.0)
    await asyncio.wait_for(channels[0].closing.wait(), 1.0)
    running.cancel()  # a second cancellation, while the stream's channel is closing
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(running, 2.0)
    assert all(c.closed for c in channels)
    assert app.hub_ids() == []
    assert_no_library_tasks()


async def test_run_returns_when_a_shutdown_elsewhere_is_cancelled(hub: FakeHub, channels: list[_SlowChannel]) -> None:
    app = new_app(hub)
    running = asyncio.create_task(app.run())
    s = await _acknowledged(app, hub)
    closing = asyncio.create_task(app.shutdown())
    await s.recv_register()
    await s.ack(ack("hub-1"))
    await s.half_closed(within=1.0)
    await asyncio.wait_for(channels[0].closing.wait(), 1.0)
    closing.cancel()
    with pytest.raises(asyncio.CancelledError):
        await closing
    await asyncio.wait_for(running, 1.0)  # run() is released all the same
    assert all(c.closed for c in channels)
    assert app.hub_ids() == []
    assert_no_library_tasks()


async def test_a_crashed_connection_is_logged_and_surfaced(
    hub: FakeHub, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken(base: float, hi: float, unit: float) -> float:
        raise RuntimeError("broken backoff")

    monkeypatch.setattr(_connection, "jitter", broken)
    app = await start_app(hub)
    s = await hub.next_stream()
    await s.recv_register()
    await s.close(grpc.StatusCode.UNAVAILABLE, "restart")  # the loop crashes computing its wait
    await eventually(
        lambda: any(
            r.levelno == logging.ERROR and "broken backoff" in r.getMessage() + str(r.exc_info) for r in caplog.records
        )
    )
    with pytest.raises(RuntimeError, match="broken backoff"):
        await app.shutdown()
    assert_no_library_tasks()


async def _crashed(hub: FakeHub, app: App) -> None:
    """Lets the app's connection crash (its backoff is broken by the caller) and waits until it did."""
    s = await hub.next_stream()
    await s.recv_register()
    await s.close(grpc.StatusCode.UNAVAILABLE, "restart")  # the loop crashes computing its wait
    await eventually(lambda: app._connections()[0].crash is not None)


def _broken(base: float, hi: float, unit: float) -> float:
    raise RuntimeError("broken backoff")


async def test_a_cancelled_run_stays_cancelled_after_a_crash(hub: FakeHub, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_connection, "jitter", _broken)
    app = new_app(hub)
    running = asyncio.create_task(app.run())
    await _crashed(hub, app)
    running.cancel()
    with pytest.raises(asyncio.CancelledError):
        await running
    assert running.cancelled()
    assert_no_library_tasks()


async def test_a_body_exception_is_kept_after_a_crash(hub: FakeHub, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_connection, "jitter", _broken)
    app = new_app(hub)

    async def body() -> None:
        async with app:
            await _crashed(hub, app)
            raise ValueError("the body failed")

    with pytest.raises(ValueError, match="the body failed"):
        await body()
    assert_no_library_tasks()


async def test_a_clean_exit_raises_the_crash(hub: FakeHub, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(_connection, "jitter", _broken)
    app = new_app(hub)

    async def body() -> None:
        async with app:
            await _crashed(hub, app)

    with pytest.raises(RuntimeError, match="broken backoff"):
        await body()
    assert_no_library_tasks()


async def test_run_restores_the_signal_handlers_it_found(hub: FakeHub) -> None:
    def mine(signum: int, frame: object) -> None:
        pass

    before = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        for sig in before:
            signal.signal(sig, mine)
        app = new_app(hub)
        running = asyncio.create_task(app.run())
        await _acknowledged(app, hub)
        assert signal.getsignal(signal.SIGTERM) is not mine  # run() listens meanwhile
        await app.shutdown()
        await asyncio.wait_for(running, 1.0)
        assert signal.getsignal(signal.SIGTERM) is mine
        assert signal.getsignal(signal.SIGINT) is mine
    finally:
        for sig, handler in before.items():
            signal.signal(sig, handler)


async def test_shutdown_ends_the_token_tasks_when_the_jwks_close_fails(
    hub: FakeHub, monkeypatch: pytest.MonkeyPatch
) -> None:
    class Source:
        async def token(self) -> AccessToken:
            return AccessToken("own-1", time.time() + 60)

    app = await start_app(hub, credentials=Source())
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))
    await eventually(lambda: any(t.get_name() == "snodra:token-renewal" for t in asyncio.all_tasks()))

    async def failing() -> None:
        raise RuntimeError("closing the JWKS failed")

    monkeypatch.setattr(app._identity, "close", failing)
    with pytest.raises(RuntimeError, match="closing the JWKS failed"):
        await app.shutdown(timeout=2.0)
    assert_no_library_tasks()  # the token renewal ended all the same


# The wait for every hub.


async def test_ready_waits_for_every_hub(hub: FakeHub, hub2: FakeHub) -> None:
    """One acknowledged hub is not enough: a configured hub still connecting holds the wait."""
    app = await start_app([hub, hub2])
    first = await acknowledged(hub, "hub-1")
    await eventually(lambda: app.hub_ids() == ["hub-1"])
    with pytest.raises(TimeoutError):
        await app.ready(0.05)
    second = await hub2.next_stream()
    await second.recv_register()
    await second.ack(ack("hub-2"))
    await app.ready(1.0)
    assert first is not None


async def test_a_refusal_ends_the_wait(hub: FakeHub, hub2: FakeHub) -> None:
    """A hub that refuses the registration ends the wait at once with the refusal, not at the timeout."""
    refusal = "type orders.PlaceOrder is owned by billing-service"
    hub2.refuse(grpc.StatusCode.PERMISSION_DENIED, refusal)
    app = await start_app([hub, hub2])
    await acknowledged(hub, "hub-1")
    started = time.monotonic()
    with pytest.raises(RegistrationRejected) as raised:
        await app.ready(5.0)
    within(time.monotonic() - started, 0.0, 1.0)
    rejection = raised.value.rejection
    assert (rejection.hub, rejection.code, rejection.message) == (
        hub2.address,
        "PERMISSION_DENIED",
        refusal,
    )
    assert str(raised.value) == (
        f"hub {hub2.address} rejected the registration of orders-service (i-1): PERMISSION_DENIED ({refusal})"
    )


async def test_a_token_failure_ends_the_wait_naming_the_credential(hub: FakeHub, token_endpoint: TokenEndpoint) -> None:
    """A stream never opened for want of an access token is a refusal of the wait, with the hub's address."""
    token_endpoint.script = [TokenAnswer(status=500, error="server_error")]
    app = new_app(
        hub,
        credentials=ClientCredentials(token_endpoint.url, "orders-service", client_secret="s3cr3t"),
    )
    await app.start()
    with pytest.raises(RegistrationRejected) as raised:
        await app.ready(5.0)
    rejection = raised.value.rejection
    assert (rejection.hub, rejection.code) == (hub.address, "UNAUTHENTICATED")
    assert str(raised.value).startswith("no access token for orders-service (i-1), not connecting to ")
    assert "500" in str(raised.value)
    assert "s3cr3t" not in str(raised.value)


# Handlers in flight.


async def test_handlers_in_flight_and_the_idle_wait(hub: FakeHub) -> None:
    app = new_app(hub)
    gate = asyncio.Event()
    ran = asyncio.Event()

    @app.command_handler
    async def hold(command: PlaceOrder) -> None:
        ran.set()
        await gate.wait()

    await app.start()
    s = await acknowledged(hub)
    assert app.handlers_in_flight == 0
    await s.send(
        forward(
            hub_pb2.Request(
                id="r-1",
                kind=hub_pb2.COMMAND,
                type="orders.PlaceOrder",
                payload=b'{"orderId":"o-1","lines":[]}',
            )
        )
    )
    await ran.wait()
    assert app.handlers_in_flight == 1
    with pytest.raises(TimeoutError):
        await app.handlers_idle(0.05)
    gate.set()
    await app.handlers_idle(1.0)
    assert app.handlers_in_flight == 0
    assert (await s.recv_reply()).WhichOneof("result") == "payload"


# The credential status.


def test_auth_status_of_an_app_without_a_credential(hub: FakeHub) -> None:
    assert new_app(hub).auth_status == AuthStatus(kind="none")


def test_auth_status_reports_a_static_token_without_showing_it(hub: FakeHub) -> None:
    app = new_app(hub, credentials=Token("s3cr3t-token"))
    status = app.auth_status
    assert (status.kind, status.token_expires_at, status.last_token_error, status.token_fetches) == (
        "token",
        None,
        None,
        0,
    )
    assert "s3cr3t-token" not in repr(status)
    assert "s3cr3t-token" not in str(status)


async def test_auth_status_reports_the_access_token_and_its_fetches(
    hub: FakeHub, token_endpoint: TokenEndpoint
) -> None:
    app = await start_app(
        hub,
        credentials=ClientCredentials(token_endpoint.url, "orders-service", client_secret="s3cr3t"),
    )
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1"))
    await eventually(lambda: app.auth_status.token_expires_at is not None)
    status = app.auth_status
    assert status.kind == "jwt"
    assert status.last_token_error is None
    assert status.token_fetches >= 1
    assert status.token_fetches == len(token_endpoint.requests)
    assert status.token_expires_at is not None
    assert status.token_expires_at > time.time()
    assert status.credentials_refreshes_sent == 0
    assert "s3cr3t" not in repr(status)


async def test_auth_status_keeps_the_last_token_error_and_clears_it_again(
    hub: FakeHub, token_endpoint: TokenEndpoint
) -> None:
    token_endpoint.script = [TokenAnswer(status=500, error="server_error")]
    token_endpoint.default = TokenAnswer(expires_in=600)
    app = await start_app(
        hub,
        credentials=ClientCredentials(token_endpoint.url, "orders-service", client_secret="s3cr3t"),
    )
    await eventually(lambda: app.auth_status.last_token_error is not None, within=3.0)
    failed = app.auth_status
    assert failed.kind == "jwt"
    assert failed.token_expires_at is None
    assert failed.token_fetches >= 1
    assert failed.last_token_error is not None
    assert "500" in failed.last_token_error
    await eventually(lambda: app.auth_status.token_expires_at is not None, within=3.0)
    assert app.auth_status.last_token_error is None


async def test_auth_status_counts_the_credentials_written_to_a_stream(hub: FakeHub, tmp_path: Path) -> None:
    file = tmp_path / "hub-token"
    file.write_text("token-initial\n")
    app = await start_app(hub, credentials=TokenFile(str(file)))
    s = await hub.next_stream()
    await s.recv_register()
    await s.ack(ack("hub-1", interval_ms=100))
    assert app.auth_status.credentials_refreshes_sent == 0
    file.write_text("token-renewed\n")
    credentials = await s.recv_credentials(within=2.0)
    assert credentials.token == "token-renewed"
    await eventually(lambda: app.auth_status.credentials_refreshes_sent == 1)


def test_auth_status_reports_the_client_certificate(hub: FakeHub, tmp_path: Path) -> None:
    ca = make_ca("operators")
    pair = ca.issue_client("orders-service")
    cert, key = tmp_path / "client.pem", tmp_path / "client-key.pem"
    key.write_bytes(pair.key_pem)
    cert.write_bytes(pair.cert_pem)
    files = ClientCertificate(str(cert), str(key))
    app = new_app(hub, client_certificate=files)
    pair_read = _tls.parse_pair(files, _tls.read_files(files), "orders-service")
    status = app.auth_status
    assert status.kind == "certificate"
    assert status.certificate_fingerprint == pair_read.fingerprint
    assert status.certificate_not_after == pair_read.not_after
    assert status.certificate_rotations == 0
    renewed = ca.issue_client("orders-service")
    key.write_bytes(renewed.key_pem)
    cert.write_bytes(renewed.cert_pem)
    assert app._certificates is not None
    app._certificates.refresh()
    rotated = app.auth_status
    assert rotated.certificate_rotations == 1
    assert rotated.certificate_fingerprint != status.certificate_fingerprint


# A service without a hub (D-29).


@message_type("test.HublessUnknown")
@dataclass
class HublessUnknown:
    value: str


@message_type("test.HublessStarted")
@dataclass
class HublessStarted:
    order_id: str


@message_type("test.HublessCharge")
@dataclass
class HublessCharge:
    order_id: str


class HublessChargeSaga:
    @saga_start("order_id")
    async def started(self, event: HublessStarted, ctx: SagaContext) -> None:
        ctx.send(HublessCharge(event.order_id))


def test_always_route_through_hub_needs_the_hub() -> None:
    with pytest.raises(ConfigurationError) as raised:
        Settings(service_name="orders-service", hub_enabled=False, always_route_through_hub=True)
    text = str(raised.value)
    for name in (
        "hub_enabled",
        "SNODRA_SERVER_ENABLED",
        "always_route_through_hub",
        "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB",
    ):
        assert name in text
    with pytest.raises(ConfigurationError, match="SNODRA_SERVER_ENABLED"):
        Settings.from_env(
            {
                "SNODRA_SERVICE_NAME": "orders-service",
                "SNODRA_SERVER_ENABLED": "false",
                "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB": "true",
            }
        )
    # Either setting alone is accepted, and a service without a hub needs no address.
    assert Settings(service_name="orders-service", hub_enabled=False).hub_enabled is False
    assert Settings(service_name="orders-service", hub_enabled=False, hub_address=()).hub_address == ()
    assert Settings(service_name="orders-service", always_route_through_hub=True).hub_enabled is True


def test_the_hub_switch_is_read_from_the_environment() -> None:
    assert Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service"}).hub_enabled is True
    off = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_ENABLED": "false"})
    assert off.hub_enabled is False


async def test_a_service_without_a_hub_answers_its_own_types_in_process() -> None:
    """D-29: with the hub off, own commands, point queries and shared queries run here; nothing else does."""
    app = App(Settings(service_name="orders-service", instance_id="i-1", hub_enabled=False, hub_address=()))
    seen: list[str] = []

    @app.command_handler
    async def place(command: PlaceOrder) -> Placed:
        seen.append(command.order_id)
        return Placed(command.order_id, 1)

    @app.query_handler
    async def get(query: GetOrder) -> Placed:
        return Placed(query.order_id, 2)

    @app.query_handler(shared=True)
    async def stock(query: GetStock) -> Stock:
        return Stock(3)

    await app.start()
    try:
        assert await app.commands.send(PlaceOrder("o-1", ["x"]), Placed) == Placed("o-1", 1)
        assert await app.queries.send(GetOrder("o-1"), Placed) == Placed("o-1", 2)
        assert await app.queries.send(GetStock("sku-1"), Stock) == Stock(3)  # shared, answered here
        assert seen == ["o-1"]
        with pytest.raises(HubError) as raised:
            await app.commands.send(HublessUnknown("x"))
        assert raised.value.code is ErrorCode.NO_HANDLER
        with pytest.raises(HubError) as raised:
            await app.queries.send(HublessUnknown("x"), HublessUnknown)
        assert raised.value.code is ErrorCode.NO_HANDLER
        started = time.monotonic()
        with pytest.raises(NeverSent, match="no hub"):
            await app.queries.scatter_gather(GetStock("sku-1"), Stock)
        with pytest.raises(NeverSent, match="no hub"):
            async with app.queries.stream(ListOrders("o-1"), Placed):
                pass
        with pytest.raises(NeverSent, match="no hub"):
            async with app.queries.subscribe(WatchOrders("t"), WatchInitial, WatchUpdate):
                pass
        within(time.monotonic() - started, 0.0, 0.5)
        with pytest.raises(RuntimeError, match="no hub"):
            await app.ready(0.1)
    finally:
        await app.shutdown()


async def test_a_saga_command_to_an_own_type_is_answered_in_process() -> None:
    charged: list[str] = []

    def register(app: App) -> None:
        app.saga("hubless-charge")(HublessChargeSaga)

        @app.command_handler
        async def charge(command: HublessCharge) -> None:
            charged.append(command.order_id)

    async with InMemory("audit", register=register) as memory:
        await memory.publish(HublessStarted("o-1"))
        await eventually(lambda: charged == ["o-1"], within=3.0)


async def test_ready_after_shutdown_is_the_shutdown_error(hub: FakeHub) -> None:
    """Nothing can acknowledge after the shutdown: the wait ends at once instead of running to its timeout (or, with
    no timeout, forever)."""
    app = await start_app(hub)
    await acknowledged(hub)
    await app.shutdown()
    started = time.monotonic()
    with pytest.raises(RuntimeError, match="shut down"):
        await asyncio.wait_for(app.ready(), 0.2)  # no timeout of its own: it must not wait
    within(time.monotonic() - started, 0.0, 0.1)


async def test_a_wait_in_flight_ends_when_the_app_shuts_down(hub: FakeHub) -> None:
    app = await start_app(hub)  # the hub never acknowledges: the wait is still running
    waiting = asyncio.create_task(app.ready(5.0))
    await asyncio.sleep(0.05)
    await app.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        await waiting


async def test_the_event_store_is_opened_at_start_and_a_failure_stops_the_start(hub: FakeHub) -> None:
    events = MemoryEventStore()
    opened: list[str] = []

    async def open_ok() -> None:
        opened.append("opened")

    events.open = open_ok  # type: ignore[attr-defined]
    app = new_app(hub, store=MemoryStore(), event_store=events)
    await app.start()
    assert opened == ["opened"]
    await app.shutdown()

    failing = MemoryEventStore()

    async def open_fail() -> None:
        raise Failed("the management API did not answer")

    failing.open = open_fail  # type: ignore[attr-defined]
    broken = new_app(hub, store=MemoryStore(), event_store=failing)
    with pytest.raises(Failed, match="management API"):
        await broken.start()
