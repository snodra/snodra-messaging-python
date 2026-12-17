"""The add-on's configuration: the environment it reads, the files it reads once, TLS, and what it prints."""

from __future__ import annotations

import datetime
import ssl
from pathlib import Path
from typing import Any, cast

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from snodra import ConfigurationError, Failed
from snodra_rabbitmq import RabbitMQConfig, RabbitMQEventStore

_VARIABLES = (
    "SNODRA_RABBITMQ_HOSTS",
    "SNODRA_RABBITMQ_PORT",
    "SNODRA_RABBITMQ_VIRTUAL_HOST",
    "SNODRA_RABBITMQ_USERNAME",
    "SNODRA_RABBITMQ_PASSWORD",
    "SNODRA_RABBITMQ_PASSWORD_FILE",
    "SNODRA_RABBITMQ_TLS",
    "SNODRA_RABBITMQ_TLS_CA_FILE",
    "SNODRA_RABBITMQ_LOAD_BALANCER",
    "SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES",
    "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS",
    "SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS",
    "SNODRA_RABBITMQ_MANAGEMENT_URL",
    "SNODRA_RABBITMQ_MANAGEMENT_USERNAME",
    "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD",
    "SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE",
    "SNODRA_RABBITMQ_MANAGEMENT_CA_FILE",
    "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS",
    "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS",
    "SNODRA_RABBITMQ_STATUS_REFRESH_MS",
    "SNODRA_RABBITMQ_REQUEST_TIMEOUT",
    "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT",
    "SNODRA_RABBITMQ_STATUS_REFRESH",
    "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL",
    "SNODRA_RABBITMQ_CONFIRM_TIMEOUT",
)


@pytest.fixture(autouse=True)
def _clean_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in _VARIABLES:
        monkeypatch.delenv(name, raising=False)


def _ca_file(directory: Path) -> str:
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test-ca")])
    now = datetime.datetime.now(datetime.UTC)
    certificate = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(minutes=1))
        .not_valid_after(now + datetime.timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(key, hashes.SHA256())
    )
    path = directory / "ca.pem"
    path.write_bytes(certificate.public_bytes(serialization.Encoding.PEM))
    return str(path)


def test_a_password_file_wins_over_the_password(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    secret = tmp_path / "password"
    secret.write_text("  from-the-file \n")
    store = RabbitMQEventStore(RabbitMQConfig(password="inline", password_file=str(secret)))
    assert store._password == "from-the-file"
    assert RabbitMQEventStore(RabbitMQConfig(password="inline"))._password == "inline"
    # The management login defaults to the stream user's, the file's password included.
    with_api = RabbitMQEventStore(
        RabbitMQConfig(password="inline", password_file=str(secret), management_url="http://rabbitmq:15672")
    )
    assert with_api._management is not None
    assert with_api._management._password == "from-the-file"

    monkeypatch.setenv("SNODRA_RABBITMQ_PASSWORD", "inline")
    monkeypatch.setenv("SNODRA_RABBITMQ_PASSWORD_FILE", f" {secret} ")
    config = RabbitMQConfig.from_env()
    assert config.password_file == str(secret)
    assert RabbitMQEventStore(config)._password == "from-the-file"


def test_a_password_file_that_cannot_be_used_is_refused(tmp_path: Path) -> None:
    empty = tmp_path / "empty"
    empty.write_text(" \n")
    for path, reason in ((str(tmp_path / "missing"), "cannot be read"), (str(empty), "is empty")):
        with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_PASSWORD_FILE") as raised:
            RabbitMQEventStore(RabbitMQConfig(password_file=path))
        assert reason in str(raised.value)
        assert path in str(raised.value)


def test_tls_without_a_ca_file_is_refused(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_TLS_CA_FILE"):
        RabbitMQConfig(tls=True)
    with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_TLS_CA_FILE"):
        RabbitMQConfig(tls=True, tls_ca_file="  ")
    monkeypatch.setenv("SNODRA_RABBITMQ_TLS", "true")
    with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_TLS_CA_FILE"):
        RabbitMQConfig.from_env()
    ca = _ca_file(tmp_path)
    monkeypatch.setenv("SNODRA_RABBITMQ_TLS_CA_FILE", ca)
    config = RabbitMQConfig.from_env()
    assert (config.tls, config.tls_ca_file, config.stream_port) == (True, ca, 5551)
    context = config.ssl_context()
    assert isinstance(context, ssl.SSLContext)
    assert context.verify_mode == ssl.CERT_REQUIRED


def test_a_ca_file_without_tls_is_ignored(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    missing = str(tmp_path / "missing.pem")
    config = RabbitMQConfig(tls_ca_file=missing)
    assert config.ssl_context() is None
    RabbitMQEventStore(config)
    monkeypatch.setenv("SNODRA_RABBITMQ_TLS_CA_FILE", missing)
    assert RabbitMQConfig.from_env().ssl_context() is None


def test_the_load_balancer_offset_store_and_confirm_variables_are_read(monkeypatch: pytest.MonkeyPatch) -> None:
    config = RabbitMQConfig.from_env()
    assert (config.load_balancer, config.offset_store_messages, config.offset_store_interval) == (False, 10_000, 5.0)
    assert config.confirm_timeout == 30.0
    monkeypatch.setenv("SNODRA_RABBITMQ_LOAD_BALANCER", "true")
    monkeypatch.setenv("SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES", "50")
    monkeypatch.setenv("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS", "1500")
    monkeypatch.setenv("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", "2500")
    config = RabbitMQConfig.from_env()
    assert (config.load_balancer, config.offset_store_messages, config.offset_store_interval) == (True, 50, 1.5)
    assert config.confirm_timeout == 2.5


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("SNODRA_RABBITMQ_PORT", "amqp"),
        ("SNODRA_RABBITMQ_PORT", "70000"),
        ("SNODRA_RABBITMQ_TLS", "maybe"),
        ("SNODRA_RABBITMQ_LOAD_BALANCER", "maybe"),
        ("SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES", "0"),
        ("SNODRA_RABBITMQ_OFFSET_STORE_MESSAGES", "many"),
        ("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS", "0"),
        ("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS", "1.5"),
        ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", "0"),
        ("SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS", "-1"),
        ("SNODRA_RABBITMQ_MANAGEMENT_URL", "ftp://rabbitmq"),
    ],
)
def test_from_env_refuses_what_it_cannot_read(monkeypatch: pytest.MonkeyPatch, variable: str, value: str) -> None:
    monkeypatch.setenv(variable, value)
    with pytest.raises(ConfigurationError, match=variable):
        RabbitMQConfig.from_env()


def test_the_management_variables_are_read(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    secret = tmp_path / "management-password"
    secret.write_text("from-the-file\n")
    ca = _ca_file(tmp_path)
    monkeypatch.setenv("SNODRA_RABBITMQ_PASSWORD", "stream-password")
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_URL", "https://rabbitmq:15671/")
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_USERNAME", "monitor")
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", "inline")
    config = RabbitMQConfig.from_env()
    assert (config.management_username, config.management_password) == ("monitor", "inline")
    management = RabbitMQEventStore(config)._management
    assert management is not None
    assert (management._username, management._password, management._context) == ("monitor", "inline", None)

    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE", str(secret))
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_CA_FILE", ca)
    config = RabbitMQConfig.from_env()
    assert (config.management_password_file, config.management_ca_file) == (str(secret), ca)
    management = RabbitMQEventStore(config)._management
    assert management is not None
    assert management._password == "from-the-file"
    assert isinstance(management._context, ssl.SSLContext)

    monkeypatch.delenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD")
    monkeypatch.delenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE")
    management = RabbitMQEventStore(RabbitMQConfig.from_env())._management
    assert management is not None
    assert management._password == "stream-password"


def test_the_management_files_are_read_only_with_a_management_url(tmp_path: Path) -> None:
    missing = str(tmp_path / "missing")
    store = RabbitMQEventStore(RabbitMQConfig(management_password_file=missing, management_ca_file=missing))
    assert store._management is None
    with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_MANAGEMENT_PASSWORD_FILE"):
        RabbitMQEventStore(RabbitMQConfig(management_url="http://rabbitmq:15672", management_password_file=missing))
    with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_MANAGEMENT_CA_FILE"):
        RabbitMQEventStore(RabbitMQConfig(management_url="https://rabbitmq:15671", management_ca_file=missing))


@pytest.mark.parametrize(
    "url",
    [
        "http://admin:S3cr3t@mq:15672",
        "https://admin:S3cr3t@mq:15671/",
        "http://S3cr3t@mq:15672",
        "admin:S3cr3t@mq:15672",
        "ftp://admin:S3cr3t@mq",
        "http://admin:S3cr3t@",
    ],
)
def test_a_management_url_with_credentials_is_refused_without_showing_them(
    monkeypatch: pytest.MonkeyPatch, url: str
) -> None:
    with pytest.raises(ConfigurationError) as made:
        RabbitMQConfig(management_url=url)
    assert "S3cr3t" not in str(made.value)
    assert "S3cr3t" not in repr(made.value)
    assert "SNODRA_RABBITMQ_MANAGEMENT_URL" in str(made.value)
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_URL", url)
    with pytest.raises(ConfigurationError) as read:
        RabbitMQConfig.from_env()
    assert "S3cr3t" not in str(read.value)
    assert "S3cr3t" not in repr(read.value)


def test_a_management_url_needs_a_host() -> None:
    for url in ("http://", "https://:15671", "http:///api"):
        with pytest.raises(ConfigurationError, match="SNODRA_RABBITMQ_MANAGEMENT_URL"):
            RabbitMQConfig(management_url=url)


def test_a_config_hides_its_passwords(tmp_path: Path) -> None:
    config = RabbitMQConfig(
        username="orders",
        password="s3cret-stream",
        password_file=str(tmp_path / "password"),
        management_url="http://rabbitmq:15672",
        management_password="s3cret-management",
    )
    for text in (repr(config), str(config), f"{config}"):
        assert "s3cret" not in text
        assert "password=<hidden>" in text
        assert "management_password=<hidden>" in text
        assert "username='orders'" in text
        assert "management_url='http://rabbitmq:15672'" in text
        assert f"password_file={str(tmp_path / 'password')!r}" in text
    assert "management_password=None" in repr(RabbitMQConfig())


class _Landing:
    """A connection that landed on the node it advertises."""

    def __init__(self, host: str, port: int) -> None:
        self.server_properties = {"advertised_host": host, "advertised_port": str(port)}
        self.closed = False

    async def close(self) -> None:
        self.closed = True


@pytest.mark.parametrize(
    ("field", "label", "variable"),
    [
        ("management_timeout", "management timeout", "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS"),
        ("confirm_timeout", "confirm timeout", "SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS"),
        ("request_timeout", "request timeout", "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS"),
        ("offset_store_interval", "offset store interval", "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS"),
        ("status_refresh", "status refresh", "SNODRA_RABBITMQ_STATUS_REFRESH_MS"),
    ],
)
def test_duration_validation_messages_use_the_shared_duration_form(field: str, label: str, variable: str) -> None:
    with pytest.raises(ConfigurationError) as zero:
        RabbitMQConfig(**{field: 0.0})  # type: ignore[arg-type]
    assert str(zero.value) == f"the {label} ({variable}) must be positive, got 0ms"
    with pytest.raises(ConfigurationError) as negative:
        RabbitMQConfig(**{field: -1.0})  # type: ignore[arg-type]
    assert str(negative.value) == f"the {label} ({variable}) must be positive, got -1s"


def test_a_negative_heartbeat_message_uses_the_shared_duration_form() -> None:
    with pytest.raises(ConfigurationError) as raised:
        RabbitMQConfig(heartbeat=-1)
    assert str(raised.value) == "the heartbeat must not be negative, got -1s"
    with pytest.raises(ConfigurationError) as hours:
        RabbitMQConfig(heartbeat=-3600)
    assert str(hours.value) == "the heartbeat must not be negative, got -1h"


async def test_a_load_balancer_connection_is_tried_until_it_lands_on_the_node() -> None:
    store = RabbitMQEventStore(RabbitMQConfig(hosts=("balancer:5552",), load_balancer=True))
    landings = [_Landing("node-b", 5552), _Landing("node-a", 5552)]
    dialled: list[tuple[str, int]] = []

    async def connect(address: tuple[str, int], **_: Any) -> _Landing:
        dialled.append(address)
        return landings.pop(0)

    store._connect = connect  # type: ignore[method-assign,assignment]
    first, second = landings
    client = await store._dial(("node-a", 5552))
    assert cast(object, client) is second
    assert first.closed
    assert not second.closed
    assert dialled == [("balancer", 5552), ("balancer", 5552)]


async def test_a_load_balancer_that_never_lands_on_the_node_fails() -> None:
    store = RabbitMQEventStore(RabbitMQConfig(hosts=("balancer:5552",), load_balancer=True))
    tries = 0

    async def connect(address: tuple[str, int], **_: Any) -> _Landing:
        nonlocal tries
        tries += 1
        return _Landing("node-b", 5552)

    store._connect = connect  # type: ignore[method-assign,assignment]
    with pytest.raises(Failed, match="32 tries"):
        await store._dial(("node-a", 5552))
    assert tries == 32


async def test_without_a_load_balancer_the_node_is_dialled_directly() -> None:
    store = RabbitMQEventStore(RabbitMQConfig(hosts=("balancer:5552",)))
    dialled: list[tuple[str, int]] = []

    async def connect(address: tuple[str, int], **_: Any) -> _Landing:
        dialled.append(address)
        return _Landing("elsewhere", 1)

    store._connect = connect  # type: ignore[method-assign,assignment]
    await store._dial(("node-a", 5552))
    assert dialled == [("node-a", 5552)]


def test_the_timings_default_to_the_shared_values_and_are_read_in_either_form(monkeypatch: pytest.MonkeyPatch) -> None:
    config = RabbitMQConfig()
    assert (config.request_timeout, config.management_timeout, config.status_refresh) == (10.0, 5.0, 5.0)
    monkeypatch.setenv("SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS", "2500")
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT", "3s")
    monkeypatch.setenv("SNODRA_RABBITMQ_STATUS_REFRESH", "1m")
    monkeypatch.setenv("SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL", "2s")
    monkeypatch.setenv("SNODRA_RABBITMQ_CONFIRM_TIMEOUT", "1m")
    config = RabbitMQConfig.from_env()
    assert (config.request_timeout, config.management_timeout, config.status_refresh) == (2.5, 3.0, 60.0)
    assert (config.offset_store_interval, config.confirm_timeout) == (2.0, 60.0)


@pytest.mark.parametrize(
    "variable",
    [
        "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS",
        "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS",
        "SNODRA_RABBITMQ_STATUS_REFRESH_MS",
        "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS",
        "SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS",
    ],
)
def test_a_duration_set_in_both_forms_is_refused_naming_both(monkeypatch: pytest.MonkeyPatch, variable: str) -> None:
    monkeypatch.setenv(variable, "1000")
    monkeypatch.setenv(variable.removesuffix("_MS"), "1s")
    with pytest.raises(ConfigurationError, match=f"{variable} and {variable.removesuffix('_MS')}"):
        RabbitMQConfig.from_env()


@pytest.mark.parametrize(
    "variable",
    [
        "SNODRA_RABBITMQ_OFFSET_STORE_INTERVAL_MS",
        "SNODRA_RABBITMQ_CONFIRM_TIMEOUT_MS",
        "SNODRA_RABBITMQ_REQUEST_TIMEOUT_MS",
        "SNODRA_RABBITMQ_STATUS_REFRESH_MS",
        "SNODRA_RABBITMQ_MANAGEMENT_TIMEOUT_MS",
    ],
)
def test_a_zero_duration_in_its_unit_form_names_that_variable_and_its_raw_value(
    monkeypatch: pytest.MonkeyPatch, variable: str
) -> None:
    unit = variable.removesuffix("_MS")
    monkeypatch.setenv(unit, "0s")
    with pytest.raises(ConfigurationError) as unit_error:
        RabbitMQConfig.from_env()
    assert f"{unit} must be positive, got 0s" in str(unit_error.value)
    assert variable not in str(unit_error.value)
    monkeypatch.delenv(unit)
    monkeypatch.setenv(variable, "0")
    with pytest.raises(ConfigurationError) as ms_error:
        RabbitMQConfig.from_env()
    assert f"{variable} must be positive, got 0" in str(ms_error.value)


@pytest.mark.parametrize("blank", ["", "  ", "\n"])
def test_a_blank_password_is_unset_and_the_default_applies(monkeypatch: pytest.MonkeyPatch, blank: str) -> None:
    monkeypatch.setenv("SNODRA_RABBITMQ_PASSWORD", blank)
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", blank)
    config = RabbitMQConfig.from_env()
    assert config.password == "guest"
    assert config.management_password is None
    assert config.management_password_value == "guest"


def test_the_constructor_trims_its_secrets_and_applies_the_defaults() -> None:
    """Like the environment variables: the constructor trims its credentials and treats blank ones as unset."""
    config = RabbitMQConfig(
        username="  monitor ",
        password="  ",
        management_username="   ",
        management_password="  ",
    )
    assert config.username == "monitor"
    assert config.password == "guest"
    assert config.management_username is None
    assert config.management_password is None
    trimmed = RabbitMQConfig(password="  stream-secret  ", management_password="  management-secret  ")
    assert (trimmed.password, trimmed.management_password) == ("stream-secret", "management-secret")
    assert trimmed.management_password_value == "management-secret"
    defaults = RabbitMQConfig(username=" ", password="\n")
    assert (defaults.username, defaults.password) == ("guest", "guest")


def test_surrounding_whitespace_is_trimmed_from_the_password_variables(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNODRA_RABBITMQ_PASSWORD", "  stream-secret  ")
    monkeypatch.setenv("SNODRA_RABBITMQ_MANAGEMENT_PASSWORD", "  management-secret  ")
    config = RabbitMQConfig.from_env()
    assert config.password == "stream-secret"
    assert config.management_password == "management-secret"


@pytest.mark.parametrize("variable", ["SNODRA_RABBITMQ_TLS", "SNODRA_RABBITMQ_LOAD_BALANCER"])
def test_a_blank_boolean_is_unset_and_on_off_are_read(monkeypatch: pytest.MonkeyPatch, variable: str) -> None:
    monkeypatch.setenv(variable, "  ")
    config = RabbitMQConfig.from_env()
    assert (config.tls, config.load_balancer) == (False, False)
    monkeypatch.setenv("SNODRA_RABBITMQ_TLS_CA_FILE", "ca.pem")
    monkeypatch.setenv(variable, "ON")
    field = "tls" if variable.endswith("_TLS") else "load_balancer"
    assert getattr(RabbitMQConfig.from_env(), field) is True
    monkeypatch.setenv(variable, "Off")
    assert getattr(RabbitMQConfig.from_env(), field) is False
