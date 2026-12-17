import uuid
from dataclasses import dataclass
from typing import Any

import pytest
from snodra import (
    ClientCertificate,
    ClientCredentials,
    ConfigurationError,
    RetryPolicy,
    SagaContext,
    Settings,
    TLSConfig,
    Token,
    TokenFile,
    message_type,
    saga_start,
)


@message_type("test.RelayStarted")
@dataclass(frozen=True)
class _RelayStarted:
    order_id: str


def _fields(name: str, value: object) -> dict[str, Any]:
    return {name: value}


def _refused(variable: str, **fields: object) -> None:
    values: dict[str, object] = {"service_name": "orders-service"} | fields
    with pytest.raises(ConfigurationError, match=variable):
        Settings(**values)  # type: ignore[arg-type]


async def test_settings_refuse_bad_values() -> None:
    with pytest.raises(ConfigurationError, match="SNODRA_SERVICE_NAME"):
        Settings.from_env({})
    _refused("SNODRA_SERVICE_NAME", service_name="")
    _refused("SNODRA_SERVICE_NAME", service_name="  ")
    _refused("SNODRA_INSTANCE_ID", instance_id="")
    _refused("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", max_concurrent_handlers=0)
    _refused("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", max_concurrent_handlers=2**32)
    _refused("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", max_concurrent_handlers=True)
    _refused("SNODRA_SERVER_MAX_SUBSCRIPTIONS", max_subscriptions=0)
    _refused("SNODRA_SERVER_MAX_SUBSCRIPTIONS", max_subscriptions=2**32)
    _refused("SNODRA_SERVER_MAX_SUBSCRIPTIONS", max_subscriptions=True)
    _refused("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", reconnect_backoff=(0, 5.0))
    _refused("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", reconnect_backoff=(-1.0, 5.0))
    _refused("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", reconnect_backoff=(2.0, 1.0))
    _refused("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", reconnect_backoff=(0.5, float("inf")))
    _refused("SNODRA_SERVER_LOAD_FACTOR", load_factor=-1)
    _refused("SNODRA_SERVER_LOAD_FACTOR", load_factor=2**32)
    _refused("SNODRA_SERVER_TAGS", tags={"": "a"})
    _refused("SNODRA_SERVER_ADDRESS", hub_address=())
    _refused("SNODRA_SERVER_ADDRESS", hub_address="h:7000")
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("",))
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("static://",))
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("dns:///hubs.internal:7000", "h:7000"))
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("dns:///hubs.internal",))
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("dns:///hubs.internal:0",))
    _refused("SNODRA_SERVER_ADDRESS", hub_address=("dns://resolver/hubs.internal:7000",))
    _refused("SNODRA_EVENTS_DEAD_LETTER_MODE", dead_letter_mode="topic")
    _refused("SNODRA_EVENTS_DEAD_LETTER_MODE", dead_letter_mode="Collection")
    _refused("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", dead_letter_retention=0.5)
    _refused("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", dead_letter_retention=float("inf"))


@pytest.mark.parametrize("address", ["http://h:7000", "https://h:7000", "static://https://h:7000", "grpc://h:7000"])
def test_a_hub_address_with_another_scheme_is_refused(address: str) -> None:
    # The accepted forms are named in the error.
    with pytest.raises(ConfigurationError) as raised:
        Settings(service_name="orders-service", hub_address=(address,))
    text = str(raised.value)
    assert address in text
    assert "SNODRA_SERVER_ADDRESS" in text
    assert "static://host:port" in text
    assert "dns:///name:port" in text


def test_accepted_hub_addresses() -> None:
    for hubs in (
        ("h:7000",),
        ("static://a:1", "b:65535"),
        ("static://h:7000", "h2:7000"),
        ("dns:///hubs.internal:7000",),
        ("[::1]:7000",),
    ):
        assert Settings(service_name="orders-service", hub_address=hubs).hub_address == hubs


@pytest.mark.parametrize(
    ("address", "expected"),
    [
        ("h:7000", ("h:7000",)),
        ("static://a:1,b:65535", ("static://a:1", "b:65535")),
        ("dns:///h:7000", ("dns:///h:7000",)),
        ("[::1]:7000", ("[::1]:7000",)),
    ],
)
def test_valid_hub_addresses_from_env(address: str, expected: tuple[str, ...]) -> None:
    settings = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_ADDRESS": address})
    assert settings.hub_address == expected


@pytest.mark.parametrize(
    "address",
    [
        "h",
        "h:0",
        "h:70000",
        "h:abc",
        "::1",
        "[::1]:0",
        "h:7000/path",
        "h:7000?q=1",
        "static://h",
        "static://h:0",
        "http://h:7000",
        "grpc://h:7000",
        "dns:///h",
        "dns:///h:0",
    ],
)
def test_invalid_hub_addresses_from_env_fail_at_startup(address: str) -> None:
    with pytest.raises(ConfigurationError) as raised:
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_ADDRESS": address})
    text = str(raised.value)
    assert "SNODRA_SERVER_ADDRESS" in text
    assert "hub_address" in text
    assert address in text
    assert "hubs" not in text


def test_settings_defaults() -> None:
    s = Settings(service_name="orders-service")
    assert s.hub_address == ("static://snodra-server:7000",)
    assert (s.max_concurrent_handlers, s.reconnect_backoff, s.load_factor, dict(s.tags)) == (256, (0.5, 5.0), 100, {})
    assert uuid.UUID(s.instance_id).version == 4
    assert Settings(service_name="orders-service").instance_id != s.instance_id  # a fresh one each time


def test_the_dead_letter_settings_default_to_a_collection_kept_30_days() -> None:
    s = Settings(service_name="orders-service")
    assert s.dead_letter_mode == "collection"
    assert s.dead_letter_retention == 30 * 24 * 60 * 60
    other = Settings(service_name="orders-service", dead_letter_mode="log", dead_letter_retention=1.0)
    assert other.dead_letter_mode == "log"


def test_the_dead_letter_settings_from_env() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    s = Settings.from_env(base | {"SNODRA_EVENTS_DEAD_LETTER_MODE": "event-store"})
    assert s.dead_letter_mode == "event-store"
    s = Settings.from_env(
        base | {"SNODRA_EVENTS_DEAD_LETTER_MODE": "LOG", "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS": "1500"}
    )
    assert (s.dead_letter_mode, s.dead_letter_retention) == ("log", 1.5)


def test_from_env() -> None:
    s = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service"})
    assert s.service_name == "orders-service"
    assert uuid.UUID(s.instance_id).version == 4
    assert s.hub_address == ("static://snodra-server:7000",)
    assert (s.max_concurrent_handlers, s.reconnect_backoff, s.load_factor, dict(s.tags)) == (256, (0.5, 5.0), 100, {})

    s = Settings.from_env(
        {
            "SNODRA_SERVICE_NAME": " orders-service ",
            "SNODRA_INSTANCE_ID": "i-7",
            "SNODRA_SERVER_ADDRESS": "hub-1:7000, static://hub-2:7000,,",
            "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS": "32",
            "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS": "250",
            "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS": "4000",
            "SNODRA_SERVER_LOAD_FACTOR": "0",
            "SNODRA_SERVER_TAGS": "zone=a, rack = r1 ,",
        }
    )
    assert (s.service_name, s.instance_id, s.hub_address) == (
        "orders-service",
        "i-7",
        ("hub-1:7000", "static://hub-2:7000"),
    )
    assert (s.max_concurrent_handlers, s.reconnect_backoff, s.load_factor) == (32, (0.25, 4.0), 0)
    assert dict(s.tags) == {"zone": "a", "rack": "r1"}

    s = Settings.from_env(
        {"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_ADDRESS": "dns:///hubs.internal:7000"}
    )
    assert s.hub_address == ("dns:///hubs.internal:7000",)

    # One bound of the backoff alone keeps the other's default.
    s = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS": "8000"})
    assert s.reconnect_backoff == (0.5, 8.0)


def test_from_env_a_blank_variable_changes_nothing() -> None:
    blank = {
        name: "  "
        for name in (
            "SNODRA_INSTANCE_ID",
            "SNODRA_SERVER_ADDRESS",
            "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS",
            "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS",
            "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS",
            "SNODRA_SERVER_LOAD_FACTOR",
            "SNODRA_SERVER_TAGS",
        )
    }
    s = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service"} | blank)
    assert s.hub_address == ("static://snodra-server:7000",)
    assert (s.max_concurrent_handlers, s.reconnect_backoff, s.load_factor, dict(s.tags)) == (256, (0.5, 5.0), 100, {})
    assert uuid.UUID(s.instance_id).version == 4
    with pytest.raises(ConfigurationError, match="SNODRA_SERVICE_NAME"):
        Settings.from_env({"SNODRA_SERVICE_NAME": " "})


def test_from_env_overrides_win() -> None:
    env = {
        "SNODRA_SERVICE_NAME": "orders-service",
        "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS": "32",
        "SNODRA_INSTANCE_ID": "i-7",
    }
    s = Settings.from_env(env, max_concurrent_handlers=4, reconnect_backoff=(0.1, 1.0))
    assert (s.service_name, s.instance_id, s.max_concurrent_handlers, s.reconnect_backoff) == (
        "orders-service",
        "i-7",
        4,
        (0.1, 1.0),
    )
    assert Settings.from_env({}, service_name="billing-service").service_name == "billing-service"


def test_from_env_reads_the_process_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNODRA_SERVICE_NAME", "orders-service")
    monkeypatch.setenv("SNODRA_INSTANCE_ID", "i-9")
    s = Settings.from_env()
    assert (s.service_name, s.instance_id) == ("orders-service", "i-9")


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "many"),
        ("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "-1"),
        ("SNODRA_SERVER_MAX_CONCURRENT_HANDLERS", "0"),
        ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "1.5"),
        ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "x"),
        ("SNODRA_SERVER_LOAD_FACTOR", "-3"),
        ("SNODRA_SERVER_TAGS", "zone"),
        ("SNODRA_SERVER_TAGS", "=a"),
        ("SNODRA_SERVER_ADDRESS", "http://h:7000"),
        ("SNODRA_SERVER_ADDRESS", " , "),
    ],
)
def test_from_env_refuses_bad_values(variable: str, value: str) -> None:
    with pytest.raises(ConfigurationError, match=variable):
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", variable: value})


def test_the_sending_settings() -> None:
    s = Settings(service_name="orders-service")
    assert (s.request_timeout, s.retry, dict(s.priorities)) == (None, None, {})
    policy = RetryPolicy(max_attempts=5)
    s = Settings(service_name="orders-service", request_timeout=2.5, retry=policy, priorities={"orders.PlaceOrder": 3})
    assert (s.request_timeout, s.retry, dict(s.priorities)) == (2.5, policy, {"orders.PlaceOrder": 3})
    _refused("SNODRA_SERVER_REQUEST_TIMEOUT_MS", request_timeout=0)
    _refused("SNODRA_SERVER_REQUEST_TIMEOUT_MS", request_timeout=-1.0)
    _refused("SNODRA_SERVER_REQUEST_TIMEOUT_MS", request_timeout=float("inf"))
    _refused("SNODRA_SERVER_REQUEST_TIMEOUT_MS", request_timeout=True)
    _refused("SNODRA_SERVER_RETRY", retry=3)
    _refused("SNODRA_SERVER_PRIORITIES", priorities={"orders.PlaceOrder": 2**31})
    _refused("SNODRA_SERVER_PRIORITIES", priorities={"orders.PlaceOrder": True})
    _refused("SNODRA_SERVER_PRIORITIES", priorities={"": 1})


def test_the_sending_settings_from_env() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    s = Settings.from_env(base | {"SNODRA_SERVER_REQUEST_TIMEOUT_MS": "0", "SNODRA_SERVER_RETRY_MAX_ATTEMPTS": "5"})
    assert (s.request_timeout, s.retry) == (None, None)  # 0 is none; retry is off unless enabled
    s = Settings.from_env(
        base
        | {
            "SNODRA_SERVER_REQUEST_TIMEOUT_MS": "1500",
            "SNODRA_SERVER_RETRY_ENABLED": "true",
            "SNODRA_SERVER_PRIORITIES": "orders.PlaceOrder=5, orders.GetOrder=-2,",
        }
    )
    assert s.request_timeout == 1.5
    assert s.retry == RetryPolicy(max_attempts=3, initial_backoff=0.1, multiplier=2.0, max_backoff=2.0)
    assert dict(s.priorities) == {"orders.PlaceOrder": 5, "orders.GetOrder": -2}
    s = Settings.from_env(
        base
        | {
            "SNODRA_SERVER_RETRY_ENABLED": "TRUE",
            "SNODRA_SERVER_RETRY_MAX_ATTEMPTS": "4",
            "SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS": "50",
            "SNODRA_SERVER_RETRY_MULTIPLIER": "1.5",
            "SNODRA_SERVER_RETRY_MAX_BACKOFF_MS": "800",
        }
    )
    assert s.retry == RetryPolicy(max_attempts=4, initial_backoff=0.05, multiplier=1.5, max_backoff=0.8)
    for multiplier in ("2.0", "1e2", "+2", "2."):
        s = Settings.from_env(
            base | {"SNODRA_SERVER_RETRY_ENABLED": "true", "SNODRA_SERVER_RETRY_MULTIPLIER": multiplier}
        )
        assert s.retry is not None
        assert s.retry.multiplier == float(multiplier)


def test_the_streaming_settings() -> None:
    s = Settings(service_name="orders-service")
    assert s.stream_credit_timeout == 600.0  # the hub's default maximum stream duration
    assert Settings(service_name="orders-service", stream_credit_timeout=0.25).stream_credit_timeout == 0.25
    _refused("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", stream_credit_timeout=0)
    _refused("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", stream_credit_timeout=-1.0)
    _refused("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", stream_credit_timeout=float("inf"))


def test_the_subscription_limit() -> None:
    assert Settings(service_name="orders-service").max_subscriptions == 1024  # the hub's default per instance
    assert (
        Settings.from_env({"SNODRA_SERVICE_NAME": "s", "SNODRA_SERVER_MAX_SUBSCRIPTIONS": "7"}).max_subscriptions == 7
    )
    assert Settings(service_name="s", max_subscriptions=1).max_subscriptions == 1
    for bad in ("0", "-1", "many"):
        with pytest.raises(ConfigurationError, match="SNODRA_SERVER_MAX_SUBSCRIPTIONS"):
            Settings.from_env({"SNODRA_SERVICE_NAME": "s", "SNODRA_SERVER_MAX_SUBSCRIPTIONS": bad})
    _refused("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", stream_credit_timeout=True)


def test_the_streaming_settings_from_env() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    assert Settings.from_env(base).stream_credit_timeout == 600.0
    assert Settings.from_env(base | {"SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS": "2000"}).stream_credit_timeout == 2.0
    for value in ("0", "-1", "soon", "1.5"):
        with pytest.raises(ConfigurationError, match="SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS"):
            Settings.from_env(base | {"SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS": value})


def test_the_status_interval() -> None:
    assert Settings(service_name="orders-service").status_interval == 5.0
    assert (
        Settings.from_env({"SNODRA_SERVICE_NAME": "s", "SNODRA_SERVER_STATUS_INTERVAL_MS": "250"}).status_interval
        == 0.25
    )
    _refused("SNODRA_SERVER_STATUS_INTERVAL_MS", status_interval=0)
    _refused("SNODRA_SERVER_STATUS_INTERVAL_MS", status_interval=-1.0)
    _refused("SNODRA_SERVER_STATUS_INTERVAL_MS", status_interval=float("inf"))
    for value in ("0", "-1", "soon", "1.5"):
        with pytest.raises(ConfigurationError, match="SNODRA_SERVER_STATUS_INTERVAL_MS"):
            Settings.from_env({"SNODRA_SERVICE_NAME": "s", "SNODRA_SERVER_STATUS_INTERVAL_MS": value})


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "-1"),
        ("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "soon"),
        ("SNODRA_SERVER_RETRY_ENABLED", "yes please"),
        ("SNODRA_SERVER_RETRY_MAX_ATTEMPTS", "0"),
        ("SNODRA_SERVER_RETRY_INITIAL_BACKOFF_MS", "-5"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "0.5"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "inf"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "Infinity"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "nan"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "two"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "1_0"),
        ("SNODRA_SERVER_RETRY_MULTIPLIER", "0x1p3"),
        ("SNODRA_SERVER_RETRY_MAX_BACKOFF_MS", "x"),
        ("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder"),
        ("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=high"),
        ("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=99999999999"),
    ],
)
def test_the_sending_settings_from_env_refuse_bad_values(variable: str, value: str) -> None:
    # A retry variable is checked even while retry is off.
    with pytest.raises(ConfigurationError, match=variable):
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", variable: value})


def test_the_event_settings() -> None:
    s = Settings(service_name="orders-service")
    assert (s.events_source, s.outbox_enabled, s.consumer_enabled) == ("snodra.events", True, True)
    assert (s.outbox_poll_interval, s.outbox_batch_size) == (0.2, 100)
    assert (s.outbox_max_attempts, s.outbox_lease, s.consumer_max_attempts) == (10, 120.0, 5)
    assert s.store_init_schema is True
    s = Settings.from_env(
        {
            "SNODRA_SERVICE_NAME": "orders-service",
            "SNODRA_EVENTS_SOURCE": "orders.events",
            "SNODRA_OUTBOX_ENABLED": "false",
            "SNODRA_OUTBOX_POLL_INTERVAL_MS": "50",
            "SNODRA_OUTBOX_BATCH_SIZE": "7",
            "SNODRA_OUTBOX_MAX_ATTEMPTS": "2",
            "SNODRA_OUTBOX_LEASE_MS": "90000",
            "SNODRA_EVENTS_CONSUMER_ENABLED": "false",
            "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS": "3",
            "SNODRA_STORE_INIT_SCHEMA": "false",
        }
    )
    assert (s.events_source, s.outbox_enabled, s.consumer_enabled) == ("orders.events", False, False)
    assert (s.outbox_poll_interval, s.outbox_batch_size) == (0.05, 7)
    assert (s.outbox_max_attempts, s.outbox_lease, s.consumer_max_attempts) == (2, 90.0, 3)
    assert s.store_init_schema is False
    assert Settings(service_name="orders-service", events_source="  orders.events  ").events_source == "orders.events"


def test_the_event_settings_refuse_bad_values() -> None:
    _refused("SNODRA_EVENTS_SOURCE", events_source="")
    _refused("SNODRA_EVENTS_SOURCE", events_source="  ")
    _refused("SNODRA_OUTBOX_ENABLED", outbox_enabled=1)
    _refused("SNODRA_EVENTS_CONSUMER_ENABLED", consumer_enabled="yes")
    _refused("SNODRA_STORE_INIT_SCHEMA", store_init_schema=1)
    _refused("SNODRA_OUTBOX_BATCH_SIZE", outbox_batch_size=0)
    _refused("SNODRA_OUTBOX_MAX_ATTEMPTS", outbox_max_attempts=0)
    _refused("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", consumer_max_attempts=0)
    _refused("SNODRA_OUTBOX_POLL_INTERVAL_MS", outbox_poll_interval=0)
    _refused("SNODRA_OUTBOX_POLL_INTERVAL_MS", outbox_poll_interval=float("inf"))
    _refused("SNODRA_OUTBOX_LEASE_MS", outbox_lease=0)
    _refused("SNODRA_OUTBOX_LEASE_MS", outbox_lease=40.0)
    for variable, value in (
        ("SNODRA_OUTBOX_ENABLED", "maybe"),
        ("SNODRA_OUTBOX_POLL_INTERVAL_MS", "0"),
        ("SNODRA_OUTBOX_BATCH_SIZE", "0"),
        ("SNODRA_OUTBOX_MAX_ATTEMPTS", "x"),
        ("SNODRA_OUTBOX_LEASE_MS", "40000"),
        ("SNODRA_EVENTS_CONSUMER_ENABLED", "on off"),
        ("SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS", "-1"),
        ("SNODRA_STORE_INIT_SCHEMA", "sometimes"),
    ):
        with pytest.raises(ConfigurationError, match=variable):
            Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", variable: value})


def test_the_identity_and_routing_settings() -> None:
    s = Settings(service_name="orders-service")
    assert (s.jwks_url, s.issuer, s.roles_claim, s.forward_jwt, s.always_route_through_hub) == (
        None,
        None,
        "roles",
        True,
        False,
    )
    s = Settings(
        service_name="orders-service",
        jwks_url="https://issuer.test/jwks",
        issuer="https://issuer.test",
        roles_claim=" realm_access.roles ",
        forward_jwt=False,
        always_route_through_hub=True,
    )
    assert (s.jwks_url, s.issuer, s.roles_claim, s.forward_jwt, s.always_route_through_hub) == (
        "https://issuer.test/jwks",
        "https://issuer.test",
        "realm_access.roles",
        False,
        True,
    )
    assert Settings(service_name="orders-service", roles_claim="  ").roles_claim == "roles"
    _refused("SNODRA_ISSUER", jwks_url="https://issuer.test/jwks")
    _refused("SNODRA_ISSUER", jwks_url="https://issuer.test/jwks", issuer=" ")
    _refused("SNODRA_JWKS_URL", jwks_url=" ", issuer="https://issuer.test")
    _refused("SNODRA_JWKS_URL", jwks_url="file:///etc/jwks.json", issuer="https://issuer.test")
    _refused("SNODRA_JWKS_URL", jwks_url="issuer.test/jwks", issuer="https://issuer.test")
    _refused("SNODRA_SECURITY_ROLES_CLAIM", roles_claim=None)
    _refused("SNODRA_SECURITY_FORWARD_JWT", forward_jwt="yes")
    _refused("SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB", always_route_through_hub=1)


def test_the_identity_and_routing_settings_from_env() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    s = Settings.from_env(
        base
        | {
            "SNODRA_JWKS_URL": " http://127.0.0.1:9000/jwks ",
            "SNODRA_ISSUER": "http://127.0.0.1:9000/issuer",
            "SNODRA_SECURITY_ROLES_CLAIM": "scope",
            "SNODRA_SECURITY_FORWARD_JWT": "false",
            "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB": "TRUE",
        }
    )
    assert (s.jwks_url, s.issuer, s.roles_claim, s.forward_jwt, s.always_route_through_hub) == (
        "http://127.0.0.1:9000/jwks",
        "http://127.0.0.1:9000/issuer",
        "scope",
        False,
        True,
    )
    blank = {
        n: " "
        for n in (
            "SNODRA_JWKS_URL",
            "SNODRA_ISSUER",
            "SNODRA_SECURITY_ROLES_CLAIM",
            "SNODRA_SECURITY_FORWARD_JWT",
            "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB",
        )
    }
    s = Settings.from_env(base | blank)
    assert (s.jwks_url, s.issuer, s.roles_claim, s.forward_jwt, s.always_route_through_hub) == (
        None,
        None,
        "roles",
        True,
        False,
    )


@pytest.mark.parametrize(
    ("env", "variable"),
    [
        ({"SNODRA_JWKS_URL": "http://127.0.0.1:9000/jwks"}, "SNODRA_ISSUER"),
        ({"SNODRA_SECURITY_FORWARD_JWT": "maybe"}, "SNODRA_SECURITY_FORWARD_JWT"),
        ({"SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB": "2"}, "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB"),
    ],
)
def test_the_identity_settings_from_env_refuse_bad_values(env: dict[str, str], variable: str) -> None:
    with pytest.raises(ConfigurationError, match=variable):
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service"} | env)


def test_the_credential_settings() -> None:
    s = Settings(service_name="orders-service", credentials=Token(" t-1 "))
    assert (s.credentials, s.tls, s.client_certificate) == (Token("t-1"), None, None)
    s = Settings(service_name="orders-service", client_certificate=ClientCertificate("c.pem", "k.pem"))
    assert s.tls == TLSConfig()  # a client certificate implies TLS
    s = Settings(service_name="orders-service", tls=TLSConfig(" ca.pem ", " hub.test "))
    assert s.tls == TLSConfig("ca.pem", "hub.test")
    _refused("SNODRA_SERVER_TOKEN", credentials=Token("  "))
    _refused("SNODRA_SERVER_TOKEN_FILE", credentials=TokenFile(" "))
    _refused("SNODRA_SERVER_OAUTH2_TOKEN_URI", credentials=ClientCredentials("idp.test/token", "c", "s"))
    _refused("SNODRA_SERVER_OAUTH2_TOKEN_URI", credentials=ClientCredentials("ftp://idp.test/token", "c", "s"))
    _refused("SNODRA_SERVER_OAUTH2_CLIENT_ID", credentials=ClientCredentials("https://idp.test/token", " ", "s"))
    _refused("SNODRA_SERVER_OAUTH2_CLIENT_SECRET", credentials=ClientCredentials("https://idp.test/token", "c"))
    _refused("SNODRA_SERVER_TLS_ENABLED", tls="on")
    _refused("SNODRA_SERVER_TLS_CLIENT_CERT_FILE", client_certificate=ClientCertificate(" ", "k.pem"))
    _refused("SNODRA_SERVER_TLS_CLIENT_KEY_FILE", client_certificate=ClientCertificate("c.pem", ""))


def test_the_credential_settings_from_env() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    assert Settings.from_env(base | {"SNODRA_SERVER_TOKEN": "t-1"}).credentials == Token("t-1")
    s = Settings.from_env(base | {"SNODRA_SERVER_TOKEN": "t-1", "SNODRA_SERVER_TOKEN_FILE": "/run/token"})
    assert s.credentials == TokenFile("/run/token")  # the file wins
    s = Settings.from_env(
        base
        | {
            "SNODRA_SERVER_OAUTH2_TOKEN_URI": "https://idp.test/token",
            "SNODRA_SERVER_OAUTH2_CLIENT_SECRET_FILE": "/run/secret",
            "SNODRA_SERVER_OAUTH2_SCOPE": "hub",
            "SNODRA_SERVER_OAUTH2_CA_FILE": "/run/idp-ca.pem",
        }
    )
    assert s.credentials == ClientCredentials(
        "https://idp.test/token",
        "orders-service",  # the service name by default
        client_secret_file="/run/secret",
        scope="hub",
        ca_file="/run/idp-ca.pem",
    )
    s = Settings.from_env(
        base
        | {
            "SNODRA_SERVER_OAUTH2_TOKEN_URI": "https://idp.test/token",
            "SNODRA_SERVER_OAUTH2_CLIENT_ID": "orders-client",
            "SNODRA_SERVER_OAUTH2_CLIENT_SECRET": "s",
        }
    )
    assert s.credentials == ClientCredentials("https://idp.test/token", "orders-client", "s")
    s = Settings.from_env(
        base
        | {
            "SNODRA_SERVER_TLS_ENABLED": "true",
            "SNODRA_SERVER_TLS_CA_FILE": "ca.pem",
            "SNODRA_SERVER_TLS_SERVER_NAME": "hub",
        }
    )
    assert (s.tls, s.client_certificate) == (TLSConfig("ca.pem", "hub"), None)
    s = Settings.from_env(
        base | {"SNODRA_SERVER_TLS_CLIENT_CERT_FILE": "c.pem", "SNODRA_SERVER_TLS_CLIENT_KEY_FILE": "k.pem"}
    )
    assert (s.tls, s.client_certificate) == (TLSConfig(), ClientCertificate("c.pem", "k.pem"))
    assert Settings.from_env(base | {"SNODRA_SERVER_TLS_ENABLED": "false"}).tls is None


@pytest.mark.parametrize(
    ("env", "variable"),
    [
        ({"SNODRA_SERVER_OAUTH2_CLIENT_ID": "c"}, "SNODRA_SERVER_OAUTH2_TOKEN_URI"),
        ({"SNODRA_SERVER_OAUTH2_SCOPE": "hub"}, "SNODRA_SERVER_OAUTH2_TOKEN_URI"),
        ({"SNODRA_SERVER_TLS_CA_FILE": "ca.pem"}, "SNODRA_SERVER_TLS_ENABLED"),
        ({"SNODRA_SERVER_TLS_SERVER_NAME": "hub"}, "SNODRA_SERVER_TLS_ENABLED"),
        ({"SNODRA_SERVER_TLS_ENABLED": "yes please"}, "SNODRA_SERVER_TLS_ENABLED"),
        ({"SNODRA_SERVER_TLS_CLIENT_CERT_FILE": "c.pem"}, "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"),
        ({"SNODRA_SERVER_TLS_CLIENT_KEY_FILE": "k.pem"}, "SNODRA_SERVER_TLS_CLIENT_CERT_FILE"),
        (
            {
                "SNODRA_SERVER_TLS_ENABLED": "false",
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE": "c",
                "SNODRA_SERVER_TLS_CLIENT_KEY_FILE": "k",
            },
            "SNODRA_SERVER_TLS_ENABLED",
        ),
        (
            {"SNODRA_SERVER_TOKEN": "t", "SNODRA_SERVER_OAUTH2_TOKEN_URI": "https://idp.test/t"},
            "SNODRA_SERVER_OAUTH2_TOKEN_URI",
        ),
        (
            {
                "SNODRA_SERVER_TOKEN": "t",
                "SNODRA_SERVER_TLS_CLIENT_CERT_FILE": "c",
                "SNODRA_SERVER_TLS_CLIENT_KEY_FILE": "k",
            },
            "SNODRA_SERVER_TLS_CLIENT_CERT_FILE",
        ),
        ({"SNODRA_SERVER_OAUTH2_TOKEN_URI": "https://idp.test/t"}, "SNODRA_SERVER_OAUTH2_CLIENT_SECRET"),
    ],
)
def test_the_credential_settings_from_env_refuse_bad_values(env: dict[str, str], variable: str) -> None:
    with pytest.raises(ConfigurationError, match=variable):
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service"} | env)


_RELAY_VARIABLES = (
    # (variable, field, value in the environment, the field's value, values the variable refuses)
    ("SNODRA_SAGAS_MAX_ATTEMPTS", "sagas_max_attempts", "3", 3, ("0", "x", "-1")),
    ("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "sagas_relay_poll_interval", "250", 0.25, ("0", "soon", "-5")),
    ("SNODRA_SAGAS_RELAY_LEASE_MS", "sagas_relay_lease", "45000", 45.0, ("0", "1.5")),
    ("SNODRA_SAGAS_RELAY_MAX_ATTEMPTS", "sagas_relay_max_attempts", "4", 4, ("0", "many")),
    ("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "sagas_relay_initial_backoff", "0", 0.0, ("-1", "x")),
    ("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "sagas_relay_max_backoff", "60000", 60.0, ("-1", "x")),
    ("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "sagas_relay_send_timeout", "20000", 20.0, ("0", "x")),
    ("SNODRA_DEADLINES_POLL_INTERVAL_MS", "deadlines_poll_interval", "2000", 2.0, ("0", "x")),
    ("SNODRA_DEADLINES_LEASE_MS", "deadlines_lease", "10000", 10.0, ("0", "x")),
    ("SNODRA_EXTERNAL_CALLS_LEASE_MS", "external_calls_lease", "60000", 60.0, ("0", "x")),
)


@pytest.mark.parametrize(("variable", "name", "text", "value", "refused"), _RELAY_VARIABLES)
def test_every_saga_relay_deadline_and_external_call_variable_is_read(
    variable: str, name: str, text: str, value: object, refused: tuple[str, ...]
) -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    assert getattr(Settings.from_env(base | {variable: text}), name) == value
    assert getattr(Settings.from_env(base | {variable: "  "}), name) == getattr(Settings(service_name="s"), name)
    for bad in refused:
        with pytest.raises(ConfigurationError, match=variable):
            Settings.from_env(base | {variable: bad})
    # The field itself is checked too, naming the variable.
    with pytest.raises(ConfigurationError, match=variable):
        Settings(service_name="orders-service", **_fields(name, -1))
    with pytest.raises(ConfigurationError, match=variable):
        Settings(service_name="orders-service", **_fields(name, True))


def test_the_sagas_switch_is_read() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    assert Settings.from_env(base).sagas_enabled is True
    assert Settings.from_env(base | {"SNODRA_SAGAS_ENABLED": "false"}).sagas_enabled is False
    with pytest.raises(ConfigurationError, match="SNODRA_SAGAS_ENABLED"):
        Settings.from_env(base | {"SNODRA_SAGAS_ENABLED": "maybe"})
    with pytest.raises(ConfigurationError, match="SNODRA_SAGAS_ENABLED"):
        Settings(service_name="orders-service", sagas_enabled=1)  # type: ignore[arg-type]


def test_a_non_finite_duration_is_refused() -> None:
    for name in ("sagas_relay_poll_interval", "sagas_relay_max_backoff", "deadlines_lease", "external_calls_lease"):
        with pytest.raises(ConfigurationError, match=name):
            Settings(service_name="orders-service", **_fields(name, float("inf")))


def test_defaults_are_the_documented_ones() -> None:
    from snodra._timings import DEFAULT_TIMINGS

    s = Settings(service_name="orders-service")
    assert s.subscription_prefix is None  # the service name
    assert (s.sagas_enabled, s.sagas_max_attempts) == (True, 5)
    assert (s.sagas_relay_poll_interval, s.sagas_relay_lease, s.sagas_relay_max_attempts) == (0.5, 30.0, 10)
    assert (s.sagas_relay_initial_backoff, s.sagas_relay_max_backoff, s.sagas_relay_send_timeout) == (1.0, 300.0, 60.0)
    assert (s.deadlines_poll_interval, s.deadlines_lease, s.external_calls_lease) == (1.0, 30.0, 300.0)
    t = DEFAULT_TIMINGS
    assert (t.saga_dispatch_poll, t.saga_dispatch_lease) == (0.5, 30.0)
    assert (t.saga_stage_max_attempts, t.saga_dispatch_max_attempts, t.saga_notice_max_attempts) == (5, 10, 10)
    assert (t.saga_dispatch_initial_backoff, t.saga_dispatch_max_backoff, t.saga_dispatch_send_timeout) == (
        1.0,
        300.0,
        60.0,
    )
    assert (t.deadline_poll, t.deadline_lease, t.external_call_lease) == (1.0, 30.0, 300.0)


def test_an_outbox_lease_at_or_below_45_seconds_is_refused() -> None:
    from snodra._outbox import OUTBOX_SEND_TIMEOUT

    assert OUTBOX_SEND_TIMEOUT == 45.0
    for lease in (40.0, 44.9, 45.0):
        _refused("SNODRA_OUTBOX_LEASE_MS", outbox_lease=lease)
    assert Settings(service_name="orders-service", outbox_lease=45.001).outbox_lease == 45.001
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    for text in ("40001", "45000"):
        with pytest.raises(ConfigurationError, match="SNODRA_OUTBOX_LEASE_MS"):
            Settings.from_env(base | {"SNODRA_OUTBOX_LEASE_MS": text})
    assert Settings.from_env(base | {"SNODRA_OUTBOX_LEASE_MS": "45001"}).outbox_lease == 45.001


def test_the_subscription_prefix_is_read_and_not_blank() -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    s = Settings.from_env(base | {"SNODRA_EVENTS_SUBSCRIPTION_PREFIX": " orders-v2 "})
    assert s.subscription_prefix == "orders-v2"
    assert Settings.from_env(base | {"SNODRA_EVENTS_SUBSCRIPTION_PREFIX": "  "}).subscription_prefix is None
    _refused("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", subscription_prefix="  ")
    _refused("SNODRA_EVENTS_SUBSCRIPTION_PREFIX", subscription_prefix=7)
    assert Settings(service_name="orders-service", subscription_prefix=" orders-v3 ").subscription_prefix == "orders-v3"


async def test_the_subscription_prefix_names_the_subscriptions(hub: Any) -> None:
    from eventhelpers import OrderPlaced
    from helpers import new_app, processors_of
    from snodra import MemoryEventStore, MemoryStore
    from snodra._eventstore import SubscriptionSpec

    for prefix, expected in ((None, "orders-service.mail"), ("orders-v2", "orders-v2.mail")):
        app = new_app(
            hub, store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False, subscription_prefix=prefix
        )

        @app.event_handler(processing_group="mail")
        async def in_mail(event: OrderPlaced) -> None:
            pass

        @app.event_handler
        async def in_default(event: OrderPlaced) -> None:
            pass

        await app.start()
        try:
            processors = processors_of(app)
            assert processors.consumer("mail").subscription == SubscriptionSpec(expected, "snodra.events")
            default = expected.rsplit(".", 1)[0] + ".default"
            assert processors.consumer("default").subscription == SubscriptionSpec(default, "snodra.events")
        finally:
            await app.shutdown()


class _RelaySaga:
    @saga_start("order_id")
    async def started(self, event: _RelayStarted, ctx: SagaContext) -> None:
        pass


async def test_settings_reach_the_relay_and_the_scheduler(hub: Any) -> None:
    from snodra import App, MemoryEventStore, MemoryStore

    settings = Settings(
        service_name="orders-service",
        instance_id="i-1",
        hub_address=(hub.address,),
        reconnect_backoff=(0.05, 0.2),
        outbox_enabled=False,
        sagas_max_attempts=3,
        sagas_relay_poll_interval=0.3,
        sagas_relay_lease=20.0,
        sagas_relay_max_attempts=4,
        sagas_relay_initial_backoff=0.0,
        sagas_relay_max_backoff=7.0,
        sagas_relay_send_timeout=15.0,
        deadlines_poll_interval=2.0,
        deadlines_lease=12.0,
        external_calls_lease=90.0,
    )
    app = App(settings, store=MemoryStore(), event_store=MemoryEventStore())
    app.saga("test.RelaySaga")(_RelaySaga)
    await app.start()
    try:
        relay, scheduler, runtime = app._saga_dispatch, app._deadlines, app._saga_runtime
        assert relay is not None
        assert scheduler is not None
        assert runtime is not None
        t = relay._timings
        assert (t.saga_dispatch_poll, t.saga_dispatch_lease, t.saga_dispatch_send_timeout) == (0.3, 20.0, 15.0)
        assert (t.saga_dispatch_max_attempts, t.saga_notice_max_attempts) == (4, 4)
        assert (t.saga_dispatch_initial_backoff, t.saga_dispatch_max_backoff) == (0.0, 7.0)
        assert (scheduler._timings.deadline_poll, scheduler._timings.deadline_lease) == (2.0, 12.0)
        assert runtime._timings.saga_stage_max_attempts == 3
        assert app._external._timings.external_call_lease == 90.0
    finally:
        await app.shutdown()


async def test_sagas_turned_off_are_not_run(hub: Any) -> None:
    from helpers import new_app

    app = new_app(hub, sagas_enabled=False)
    app.saga("test.RelaySaga")(_RelaySaga)
    await app.start()  # no store needed: the saga is not run
    try:
        assert (app._saga_runtime, app._saga_dispatch, app._deadlines, app._processors) == (None, None, None, None)
    finally:
        await app.shutdown()


_OLD_NAMES = (
    ("SNODRA_RECONNECT_BACKOFF_MIN_MS", "SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS"),
    ("SNODRA_RECONNECT_BACKOFF_MAX_MS", "SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS"),
    ("SNODRA_MAX_CONCURRENT_HANDLERS", "SNODRA_SERVER_MAX_CONCURRENT_HANDLERS"),
    ("SNODRA_SERVER_TLS", "SNODRA_SERVER_TLS_ENABLED"),
    ("SNODRA_SERVER_TLS_CA", "SNODRA_SERVER_TLS_CA_FILE"),
    ("SNODRA_SERVER_TLS_CLIENT_CERT", "SNODRA_SERVER_TLS_CLIENT_CERT_FILE"),
    ("SNODRA_SERVER_TLS_CLIENT_KEY", "SNODRA_SERVER_TLS_CLIENT_KEY_FILE"),
    ("SNODRA_SERVER_OAUTH2_CA", "SNODRA_SERVER_OAUTH2_CA_FILE"),
    ("SNODRA_CONSUMER_ENABLED", "SNODRA_EVENTS_CONSUMER_ENABLED"),
    ("SNODRA_CONSUMER_MAX_ATTEMPTS", "SNODRA_EVENTS_CONSUMER_MAX_ATTEMPTS"),
    ("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT"),
    ("SNODRA_KAFKA_BOOTSTRAP", "SNODRA_KAFKA_BOOTSTRAP_SERVERS"),
    ("SNODRA_STORE_SQL_DRIVER", "SNODRA_STORE_SQL_DIALECT"),
    ("SNODRA_KAFKA_TOPIC", "SNODRA_EVENTS_SOURCE"),
    ("SNODRA_KAFKA_DEAD_LETTER_MODE", "SNODRA_EVENTS_DEAD_LETTER_MODE"),
    ("SNODRA_KAFKA_DEAD_LETTER_RETENTION_MS", "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS"),
)


@pytest.mark.parametrize(("old", "new"), _OLD_NAMES)
def test_an_old_name_is_refused_naming_its_replacement(old: str, new: str) -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    for env in ({old: "1"}, {old: "1", new: "1"}):
        with pytest.raises(ConfigurationError, match=f"{old} is no longer read, use {new}"):
            Settings.from_env(base | env)


def test_the_old_dead_letter_mode_value_is_refused_naming_its_replacement() -> None:
    with pytest.raises(ConfigurationError, match=r"SNODRA_EVENTS_DEAD_LETTER_MODE=topic.*event-store"):
        Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_EVENTS_DEAD_LETTER_MODE": "topic"})


_DURATIONS = (
    # (canonical variable, field, unit-form value, the field's value)
    ("SNODRA_SERVER_STATUS_INTERVAL_MS", "status_interval", "2s", 2.0),
    ("SNODRA_SERVER_REQUEST_TIMEOUT_MS", "request_timeout", "3s", 3.0),
    ("SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS", "stream_credit_timeout", "1m", 60.0),
    ("SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS", "reconnect_backoff", "100ms", (0.1, 5.0)),
    ("SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS", "reconnect_backoff", "10s", (0.5, 10.0)),
    ("SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS", "dead_letter_retention", "1d", 86400.0),
    ("SNODRA_OUTBOX_POLL_INTERVAL_MS", "outbox_poll_interval", "1s", 1.0),
    ("SNODRA_OUTBOX_LEASE_MS", "outbox_lease", "2m", 120.0),
    ("SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS", "sagas_relay_poll_interval", "2s", 2.0),
    ("SNODRA_SAGAS_RELAY_LEASE_MS", "sagas_relay_lease", "1m", 60.0),
    ("SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS", "sagas_relay_initial_backoff", "0", 0.0),
    ("SNODRA_SAGAS_RELAY_MAX_BACKOFF_MS", "sagas_relay_max_backoff", "1h", 3600.0),
    ("SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS", "sagas_relay_send_timeout", "30s", 30.0),
    ("SNODRA_DEADLINES_POLL_INTERVAL_MS", "deadlines_poll_interval", "5s", 5.0),
    ("SNODRA_DEADLINES_LEASE_MS", "deadlines_lease", "1m", 60.0),
    ("SNODRA_EXTERNAL_CALLS_LEASE_MS", "external_calls_lease", "10m", 600.0),
)


@pytest.mark.parametrize(("variable", "name", "text", "expected"), _DURATIONS)
def test_every_duration_takes_its_unit_form_and_never_both(
    variable: str, name: str, text: str, expected: object
) -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    unit = variable.removesuffix("_MS")
    assert getattr(Settings.from_env(base | {unit: text}), name) == expected
    with pytest.raises(ConfigurationError, match=f"{variable} and {unit} are both set"):
        Settings.from_env(base | {variable: "1000", unit: "1s"})
    for bad in ("PT5S", "1.5s"):
        with pytest.raises(ConfigurationError, match=unit):
            Settings.from_env(base | {unit: bad})
    with pytest.raises(ConfigurationError, match=variable):
        Settings.from_env(base | {variable: "5s"})


@pytest.mark.parametrize(
    "variable",
    [
        "SNODRA_SERVER_STATUS_INTERVAL_MS",
        "SNODRA_SERVER_STREAM_CREDIT_TIMEOUT_MS",
        "SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS",
        "SNODRA_OUTBOX_POLL_INTERVAL_MS",
        "SNODRA_OUTBOX_LEASE_MS",
        "SNODRA_SAGAS_RELAY_POLL_INTERVAL_MS",
        "SNODRA_SAGAS_RELAY_LEASE_MS",
        "SNODRA_SAGAS_RELAY_SEND_TIMEOUT_MS",
        "SNODRA_DEADLINES_POLL_INTERVAL_MS",
        "SNODRA_DEADLINES_LEASE_MS",
        "SNODRA_EXTERNAL_CALLS_LEASE_MS",
    ],
)
def test_a_zero_duration_names_the_variable_that_was_set_and_its_raw_value(variable: str) -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    unit = variable.removesuffix("_MS")
    with pytest.raises(ConfigurationError) as unit_error:
        Settings.from_env(base | {unit: "0s"})
    assert f"{unit} must be positive, got 0s" in str(unit_error.value)
    assert variable not in str(unit_error.value)
    with pytest.raises(ConfigurationError) as ms_error:
        Settings.from_env(base | {variable: "0"})
    assert f"{variable} must be positive, got 0" in str(ms_error.value)


@pytest.mark.parametrize(
    "variable",
    [
        "SNODRA_SERVER_ENABLED",
        "SNODRA_SERVER_TLS_ENABLED",
        "SNODRA_SERVER_RETRY_ENABLED",
        "SNODRA_SERVER_ALWAYS_ROUTE_THROUGH_HUB",
        "SNODRA_SECURITY_FORWARD_JWT",
        "SNODRA_OUTBOX_ENABLED",
        "SNODRA_EVENTS_CONSUMER_ENABLED",
        "SNODRA_SAGAS_ENABLED",
        "SNODRA_STORE_INIT_SCHEMA",
    ],
)
def test_a_blank_boolean_is_unset_and_the_default_applies(variable: str) -> None:
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    assert Settings.from_env(base | {variable: "  "}, instance_id="i-1") == Settings.from_env(base, instance_id="i-1")


def test_a_blank_tls_flag_means_no_tls() -> None:
    s = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_SERVER_TLS_ENABLED": ""})
    assert s.tls is None


@pytest.mark.parametrize(("text", "expected"), [("ON", True), ("off", False), ("Yes", True), ("0", False)])
def test_a_boolean_takes_on_off_yes_no_in_any_case(text: str, expected: bool) -> None:
    s = Settings.from_env({"SNODRA_SERVICE_NAME": "orders-service", "SNODRA_OUTBOX_ENABLED": text})
    assert s.outbox_enabled is expected


def test_the_settings_fields_carry_the_shared_names() -> None:
    policy = RetryPolicy(max_attempts=4)
    s = Settings(
        service_name="orders-service",
        instance_id="i-9",
        hub_address=("hub-1:7000", "hub-2:7000"),
        max_concurrent_handlers=8,
        request_timeout=2.0,
        retry=policy,
        sagas_max_attempts=2,
        deadlines_poll_interval=3.0,
        external_calls_lease=60.0,
    )
    assert (s.service_name, s.instance_id, s.hub_address) == ("orders-service", "i-9", ("hub-1:7000", "hub-2:7000"))
    assert (s.max_concurrent_handlers, s.request_timeout, s.retry) == (8, 2.0, policy)
    assert (s.sagas_max_attempts, s.deadlines_poll_interval, s.external_calls_lease) == (2, 3.0, 60.0)


def test_a_saga_relay_lease_at_or_below_the_heartbeat_floor_is_refused() -> None:
    for lease, shown in ((0.001, "1ms"), (0.004, "4ms"), (0.01, "10ms")):
        with pytest.raises(ConfigurationError, match="SNODRA_SAGAS_RELAY_LEASE_MS") as raised:
            Settings(service_name="orders-service", sagas_relay_lease=lease)
        assert str(raised.value).startswith(
            "sagas_relay_lease (SNODRA_SAGAS_RELAY_LEASE_MS) must be longer than the heartbeat floor (10ms), "
            f"was {shown}: "
        )
    assert Settings(service_name="orders-service", sagas_relay_lease=0.011).sagas_relay_lease == 0.011
    base = {"SNODRA_SERVICE_NAME": "orders-service"}
    with pytest.raises(ConfigurationError, match="SNODRA_SAGAS_RELAY_LEASE_MS") as raised:
        Settings.from_env(base | {"SNODRA_SAGAS_RELAY_LEASE_MS": "10"})
    assert str(raised.value).startswith(
        "SNODRA_SAGAS_RELAY_LEASE_MS must be longer than the heartbeat floor (10ms), was 10ms: "
    )
    with pytest.raises(ConfigurationError, match="SNODRA_SAGAS_RELAY_LEASE") as raised:
        Settings.from_env(base | {"SNODRA_SAGAS_RELAY_LEASE": "10ms"})
    text = str(raised.value)
    assert text.startswith("SNODRA_SAGAS_RELAY_LEASE must be longer than the heartbeat floor (10ms), was 10ms: ")
    assert "SNODRA_SAGAS_RELAY_LEASE_MS" not in text
    assert Settings.from_env(base | {"SNODRA_SAGAS_RELAY_LEASE_MS": "11"}).sagas_relay_lease == 0.011


def test_duration_validation_messages_use_the_shared_duration_form() -> None:
    def message(**fields: object) -> str:
        with pytest.raises(ConfigurationError) as raised:
            Settings(service_name="orders-service", **fields)  # type: ignore[arg-type]
        return str(raised.value)

    assert message(request_timeout=0).endswith(
        "request_timeout (SNODRA_SERVER_REQUEST_TIMEOUT_MS) must be a positive number of seconds or None, got 0ms"
    )
    assert message(request_timeout=-1.0).endswith("got -1s")
    assert message(stream_credit_timeout=0.0).endswith("got 0ms")
    assert message(status_interval=0.0).endswith("got 0ms")
    assert message(outbox_poll_interval=0.0).endswith(
        "outbox_poll_interval (SNODRA_OUTBOX_POLL_INTERVAL_MS) must be a positive number of seconds, got 0ms"
    )
    assert message(outbox_lease=0.0).endswith(
        "outbox_lease (SNODRA_OUTBOX_LEASE_MS) must be a positive number of seconds, got 0ms"
    )
    assert message(dead_letter_retention=0.5).endswith(
        "dead_letter_retention (SNODRA_EVENTS_DEAD_LETTER_RETENTION_MS) must be at least 1s, got 500ms"
    )
    assert message(dead_letter_retention=-1.0).endswith("got -1s")
    assert message(deadlines_poll_interval=0.0).endswith(
        "deadlines_poll_interval (SNODRA_DEADLINES_POLL_INTERVAL_MS) must be a positive number of seconds, got 0ms"
    )
    assert message(sagas_relay_initial_backoff=-1.0).endswith(
        "sagas_relay_initial_backoff (SNODRA_SAGAS_RELAY_INITIAL_BACKOFF_MS) must be a finite number of seconds, "
        "0 or more, got -1s"
    )
    assert message(reconnect_backoff=(0, 5.0)).endswith(
        "the reconnect backoff minimum (reconnect_backoff, SNODRA_SERVER_RECONNECT_BACKOFF_MIN_MS) must be positive, "
        "got 0ms"
    )
    assert message(reconnect_backoff=(2.0, 1.0)).endswith(
        "the reconnect backoff maximum (reconnect_backoff, SNODRA_SERVER_RECONNECT_BACKOFF_MAX_MS) must be finite "
        "and not below the minimum 2s, got 1s"
    )


def test_a_retention_not_longer_than_the_lease_it_guards_is_refused() -> None:
    from snodra import App, MemoryStore, StoreRetentions

    class RetainingMemoryStore(MemoryStore):
        def __init__(self, retentions: StoreRetentions) -> None:
            super().__init__()
            self._retentions = retentions

        def retentions(self) -> StoreRetentions:
            return self._retentions

    long = 24 * 3600.0
    for retentions, message in (
        (
            StoreRetentions(external_calls=300.0, sagas_dispatch=long),
            "SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 5m is not "
            "longer than 5m",
        ),
        (
            StoreRetentions(external_calls=long, sagas_dispatch=30.0),
            "SNODRA_SAGAS_DISPATCH_RETENTION_MS must be longer than SNODRA_SAGAS_RELAY_LEASE_MS: 30s is not longer "
            "than 30s",
        ),
        (
            StoreRetentions(external_calls=120.0, sagas_dispatch=long),
            "SNODRA_EXTERNAL_CALLS_RETENTION_MS must be longer than SNODRA_EXTERNAL_CALLS_LEASE_MS: 2m is not "
            "longer than 5m",
        ),
    ):
        settings = Settings(service_name="orders-service")
        store = RetainingMemoryStore(retentions)
        if retentions.external_calls == 120.0:
            settings = Settings(service_name="orders-service", external_calls_lease=300.0)
        with pytest.raises(ConfigurationError) as raised:
            App(settings, store=store)
        assert message in str(raised.value)
    App(Settings(service_name="orders-service"), store=RetainingMemoryStore(StoreRetentions(long, long)))
