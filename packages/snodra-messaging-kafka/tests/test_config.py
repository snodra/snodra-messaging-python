"""The Kafka add-on's settings: the shared variables, the security subset on aiokafka's arguments, the pairs and the
clash with the pass-through (https://snodra.damoreira.com/docs/library-authors/configuration/#kafka-add-on)."""

import ssl
from pathlib import Path
from typing import Any

import pytest
from snodra import ConfigurationError
from snodra_kafka import DEFAULT_BOOTSTRAP, KafkaConfig, KafkaEventStore


def _ca(tmp_path: Path) -> Path:
    from certs import make_ca

    path = tmp_path / "ca.pem"
    path.write_bytes(make_ca("brokers").cert_pem)
    return path


def test_duration_validation_messages_use_the_shared_duration_form() -> None:
    cases = (
        (
            {"request_timeout_ms": 0, "session_timeout_ms": 0},
            "the Kafka request timeout must be at least 1ms, got 0ms",
        ),
        (
            {"request_timeout_ms": 1000, "session_timeout_ms": 0},
            "the Kafka session timeout must be at least 1ms, got 0ms",
        ),
        (
            {"status_refresh": 0.0},
            "the Kafka status refresh (SNODRA_KAFKA_STATUS_REFRESH_MS) must be positive, got 0ms",
        ),
        (
            {"status_refresh": -1.0},
            "the Kafka status refresh (SNODRA_KAFKA_STATUS_REFRESH_MS) must be positive, got -1s",
        ),
        (
            {"admin_timeout": 0.0},
            "the Kafka admin timeout (SNODRA_KAFKA_ADMIN_TIMEOUT_MS) must be positive, got 0ms",
        ),
        (
            {"admin_timeout": -1.0},
            "the Kafka admin timeout (SNODRA_KAFKA_ADMIN_TIMEOUT_MS) must be positive, got -1s",
        ),
    )
    for fields, expected in cases:
        with pytest.raises(ConfigurationError) as raised:
            KafkaConfig(**fields)
        assert str(raised.value) == expected


def test_the_defaults_are_the_shared_ones() -> None:
    config = KafkaConfig.from_env({})
    assert DEFAULT_BOOTSTRAP == "broker:19092"
    assert config.bootstrap_servers == "broker:19092"
    assert (config.admin_timeout, config.status_refresh, config.max_poll_records) == (10.0, 1.0, 100)
    # The subset has no defaults: nothing is set, the client's own default applies.
    settings = config.consumer_settings("c-1")
    for key in ("security_protocol", "sasl_mechanism", "sasl_plain_username", "sasl_plain_password", "ssl_context"):
        assert key not in settings


def test_the_shared_variables_are_read() -> None:
    config = KafkaConfig.from_env(
        {
            "SNODRA_KAFKA_BOOTSTRAP_SERVERS": " k1:9092,k2:9092 ",
            "SNODRA_KAFKA_ADMIN_TIMEOUT": "20s",
            "SNODRA_KAFKA_STATUS_REFRESH_MS": "500",
            "SNODRA_KAFKA_MAX_POLL_RECORDS": "7",
            "SNODRA_KAFKA_SECURITY_PROTOCOL": "sasl_plaintext",
            "SNODRA_KAFKA_SASL_MECHANISM": "scram-sha-512",
            "SNODRA_KAFKA_SASL_USERNAME": "orders",
            "SNODRA_KAFKA_SASL_PASSWORD": "s3cret",
        }
    )
    assert config.bootstrap_servers == "k1:9092,k2:9092"
    assert (config.admin_timeout, config.status_refresh, config.max_poll_records) == (20.0, 0.5, 7)
    for settings in (config.consumer_settings("c-1"), config.producer_settings(), config.admin_settings("a-1")):
        assert settings["security_protocol"] == "SASL_PLAINTEXT"
        assert settings["sasl_mechanism"] == "SCRAM-SHA-512"
        assert (settings["sasl_plain_username"], settings["sasl_plain_password"]) == ("orders", "s3cret")
    assert "s3cret" not in repr(config)


def test_a_blank_variable_is_unset() -> None:
    blank = {
        name: " "
        for name in (
            "SNODRA_KAFKA_BOOTSTRAP_SERVERS",
            "SNODRA_KAFKA_SECURITY_PROTOCOL",
            "SNODRA_KAFKA_SASL_USERNAME",
            "SNODRA_KAFKA_SASL_PASSWORD",
            "SNODRA_KAFKA_ADMIN_TIMEOUT_MS",
            "SNODRA_KAFKA_MAX_POLL_RECORDS",
        )
    }
    assert KafkaConfig.from_env(blank) == KafkaConfig.from_env({})


def test_the_sasl_password_is_trimmed_from_the_environment_and_in_code() -> None:
    env = {
        "SNODRA_KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT",
        "SNODRA_KAFKA_SASL_MECHANISM": "PLAIN",
        "SNODRA_KAFKA_SASL_USERNAME": " orders ",
        "SNODRA_KAFKA_SASL_PASSWORD": "  s3cret  ",
    }
    config = KafkaConfig.from_env(env)
    assert (config.sasl_username, config.sasl_password) == ("orders", "s3cret")
    assert config.producer_settings()["sasl_plain_password"] == "s3cret"
    direct = KafkaConfig(sasl_mechanism="PLAIN", sasl_username="orders", sasl_password="  s3cret  ")
    assert direct.sasl_password == "s3cret"


def test_the_old_bootstrap_name_is_refused_naming_its_replacement() -> None:
    for env in (
        {"SNODRA_KAFKA_BOOTSTRAP": "k:1"},
        {"SNODRA_KAFKA_BOOTSTRAP": "k:1", "SNODRA_KAFKA_BOOTSTRAP_SERVERS": "k:1"},
    ):
        with pytest.raises(
            ConfigurationError, match="SNODRA_KAFKA_BOOTSTRAP is no longer read, use SNODRA_KAFKA_BOOTSTRAP_SERVERS"
        ):
            KafkaConfig.from_env(env)


@pytest.mark.parametrize(
    ("env", "named"),
    [
        ({"SNODRA_KAFKA_ADMIN_TIMEOUT_MS": "10000", "SNODRA_KAFKA_ADMIN_TIMEOUT": "10s"}, "SNODRA_KAFKA_ADMIN_TIMEOUT"),
        ({"SNODRA_KAFKA_STATUS_REFRESH": "PT1S"}, "SNODRA_KAFKA_STATUS_REFRESH"),
        ({"SNODRA_KAFKA_MAX_POLL_RECORDS": "many"}, "SNODRA_KAFKA_MAX_POLL_RECORDS"),
        ({"SNODRA_KAFKA_MAX_POLL_RECORDS": "0"}, "SNODRA_KAFKA_MAX_POLL_RECORDS"),
        ({"SNODRA_KAFKA_SECURITY_PROTOCOL": "TLS"}, "SNODRA_KAFKA_SECURITY_PROTOCOL"),
        ({"SNODRA_KAFKA_SASL_MECHANISM": "GSSAPI"}, "SNODRA_KAFKA_SASL_MECHANISM"),
    ],
)
def test_a_value_that_does_not_read_is_refused_naming_the_variable(env: dict[str, str], named: str) -> None:
    with pytest.raises(ConfigurationError, match=named):
        KafkaConfig.from_env(env)


@pytest.mark.parametrize("variable", ["SNODRA_KAFKA_ADMIN_TIMEOUT_MS", "SNODRA_KAFKA_STATUS_REFRESH_MS"])
def test_a_zero_duration_in_its_unit_form_names_that_variable_and_its_raw_value(variable: str) -> None:
    unit = variable.removesuffix("_MS")
    with pytest.raises(ConfigurationError) as unit_error:
        KafkaConfig.from_env({unit: "0s"})
    assert f"{unit} must be positive, got 0s" in str(unit_error.value)
    assert variable not in str(unit_error.value)
    with pytest.raises(ConfigurationError) as ms_error:
        KafkaConfig.from_env({variable: "0"})
    assert f"{variable} must be positive, got 0" in str(ms_error.value)


@pytest.mark.parametrize(
    ("env", "set_", "needed"),
    [
        (
            {"SNODRA_KAFKA_SASL_USERNAME": "u", "SNODRA_KAFKA_SASL_MECHANISM": "PLAIN"},
            "SNODRA_KAFKA_SASL_USERNAME",
            "SNODRA_KAFKA_SASL_PASSWORD",
        ),
        ({"SNODRA_KAFKA_SASL_PASSWORD": "p"}, "SNODRA_KAFKA_SASL_PASSWORD", "SNODRA_KAFKA_SASL_USERNAME"),
        (
            {"SNODRA_KAFKA_SASL_PASSWORD_FILE": "/run/p"},
            "SNODRA_KAFKA_SASL_PASSWORD_FILE",
            "SNODRA_KAFKA_SASL_USERNAME",
        ),
        (
            {"SNODRA_KAFKA_SASL_USERNAME": "u", "SNODRA_KAFKA_SASL_PASSWORD": "p"},
            "SNODRA_KAFKA_SASL_USERNAME",
            "SNODRA_KAFKA_SASL_MECHANISM",
        ),
        (
            {"SNODRA_KAFKA_TLS_CLIENT_CERT_FILE": "c.pem"},
            "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE",
            "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE",
        ),
        (
            {"SNODRA_KAFKA_TLS_CLIENT_KEY_FILE": "k.pem"},
            "SNODRA_KAFKA_TLS_CLIENT_KEY_FILE",
            "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE",
        ),
    ],
)
def test_an_incomplete_pair_is_refused_naming_both(env: dict[str, str], set_: str, needed: str) -> None:
    with pytest.raises(ConfigurationError) as raised:
        KafkaConfig.from_env(env)
    assert set_ in str(raised.value)
    assert needed in str(raised.value)


def test_a_mechanism_alone_and_a_ca_alone_are_complete() -> None:
    assert KafkaConfig(sasl_mechanism="PLAIN").producer_settings()["sasl_mechanism"] == "PLAIN"
    assert KafkaConfig(tls_ca_file="ca.pem").tls_ca_file == "ca.pem"


@pytest.mark.parametrize(
    ("subset", "option", "variable"),
    [
        ({"security_protocol": "SSL"}, "security_protocol", "SNODRA_KAFKA_SECURITY_PROTOCOL"),
        ({"sasl_mechanism": "PLAIN"}, "sasl_mechanism", "SNODRA_KAFKA_SASL_MECHANISM"),
        (
            {"sasl_mechanism": "PLAIN", "sasl_username": "u", "sasl_password": "p"},
            "sasl_plain_username",
            "SNODRA_KAFKA_SASL_USERNAME",
        ),
        (
            {"sasl_mechanism": "PLAIN", "sasl_username": "u", "sasl_password": "p"},
            "sasl_plain_password",
            "SNODRA_KAFKA_SASL_PASSWORD",
        ),
        ({"tls_ca_file": "ca.pem"}, "ssl_context", "SNODRA_KAFKA_TLS_CA_FILE"),
        (
            {"tls_client_cert_file": "c.pem", "tls_client_key_file": "k.pem"},
            "ssl_context",
            "SNODRA_KAFKA_TLS_CLIENT_CERT_FILE",
        ),
    ],
)
def test_a_subset_setting_and_its_client_option_both_set_are_refused_naming_both(
    subset: dict[str, str], option: str, variable: str
) -> None:
    with pytest.raises(ConfigurationError) as raised:
        KafkaConfig(**subset, client_options={option: "x"})  # type: ignore[arg-type]
    assert variable in str(raised.value)
    assert option in str(raised.value)


def test_the_pass_through_alone_reaches_every_client_and_refuses_what_the_store_sets() -> None:
    config = KafkaConfig(client_options={"security_protocol": "SASL_SSL", "connections_max_idle_ms": 1000})
    assert config.producer_settings()["security_protocol"] == "SASL_SSL"
    assert config.consumer_settings("c")["connections_max_idle_ms"] == 1000
    assert "SASL_SSL" not in repr(config)
    for fixed in ("bootstrap_servers", "enable_auto_commit", "acks", "group_id"):
        with pytest.raises(ConfigurationError, match=fixed):
            KafkaConfig(client_options={fixed: "x"})
    with pytest.raises(ConfigurationError, match="no_such_option"):
        KafkaConfig(client_options={"no_such_option": 1})


def test_tls_files_become_an_ssl_context_and_the_password_file_wins(tmp_path: Path) -> None:
    ca = _ca(tmp_path)
    secret = tmp_path / "password"
    secret.write_text(" from-file \n")
    config = KafkaConfig.from_env(
        {
            "SNODRA_KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
            "SNODRA_KAFKA_SASL_MECHANISM": "PLAIN",
            "SNODRA_KAFKA_SASL_USERNAME": "orders",
            "SNODRA_KAFKA_SASL_PASSWORD": "ignored",
            "SNODRA_KAFKA_SASL_PASSWORD_FILE": str(secret),
            "SNODRA_KAFKA_TLS_CA_FILE": str(ca),
        }
    )
    settings = config.producer_settings()
    assert settings["sasl_plain_password"] == "from-file"
    assert isinstance(settings["ssl_context"], ssl.SSLContext)
    assert settings["ssl_context"].verify_mode == ssl.CERT_REQUIRED


def test_a_file_that_cannot_be_used_fails_the_store_naming_the_variable(tmp_path: Path) -> None:
    for env, variable in (
        ({"SNODRA_KAFKA_TLS_CA_FILE": str(tmp_path / "none.pem")}, "SNODRA_KAFKA_TLS_CA_FILE"),
        (
            {
                "SNODRA_KAFKA_SASL_MECHANISM": "PLAIN",
                "SNODRA_KAFKA_SASL_USERNAME": "u",
                "SNODRA_KAFKA_SASL_PASSWORD_FILE": str(tmp_path / "none"),
            },
            "SNODRA_KAFKA_SASL_PASSWORD_FILE",
        ),
    ):
        with pytest.raises(ConfigurationError, match=variable):
            KafkaEventStore(KafkaConfig.from_env(env))


def test_without_a_protocol_the_files_ask_for_tls_and_a_user_for_sasl(tmp_path: Path) -> None:
    ca = str(_ca(tmp_path))
    sasl: dict[str, Any] = {"sasl_mechanism": "PLAIN", "sasl_username": "u", "sasl_password": "p"}
    assert KafkaConfig(tls_ca_file=ca).producer_settings()["security_protocol"] == "SSL"
    assert KafkaConfig(**sasl).producer_settings()["security_protocol"] == "SASL_PLAINTEXT"
    assert KafkaConfig(tls_ca_file=ca, **sasl).producer_settings()["security_protocol"] == "SASL_SSL"
    with pytest.raises(ConfigurationError, match="SNODRA_KAFKA_SECURITY_PROTOCOL"):
        KafkaConfig(security_protocol="PLAINTEXT", tls_ca_file=ca)
    with pytest.raises(ConfigurationError, match="SNODRA_KAFKA_SECURITY_PROTOCOL"):
        KafkaConfig(security_protocol="SSL", **sasl)


def test_a_client_certificate_is_loaded_into_the_ssl_context(tmp_path: Path) -> None:
    from certs import make_ca

    ca = make_ca("brokers")
    pair = ca.issue_client("orders-service")
    (tmp_path / "c.pem").write_bytes(pair.cert_pem)
    (tmp_path / "k.pem").write_bytes(pair.key_pem)
    config = KafkaConfig(tls_client_cert_file=str(tmp_path / "c.pem"), tls_client_key_file=str(tmp_path / "k.pem"))
    settings = config.consumer_settings("c-1")
    assert settings["security_protocol"] == "SSL"
    assert isinstance(settings["ssl_context"], ssl.SSLContext)
    (tmp_path / "k.pem").write_bytes(make_ca("other").issue_client("x").key_pem)
    with pytest.raises(ConfigurationError, match="SNODRA_KAFKA_TLS_CLIENT_CERT_FILE"):
        KafkaEventStore(
            KafkaConfig(tls_client_cert_file=str(tmp_path / "c.pem"), tls_client_key_file=str(tmp_path / "k.pem"))
        )


def test_a_partner_source_takes_the_service_servers_not_its_security() -> None:
    from snodra_kafka import ExternalSourceConfig, KafkaExternalSource

    own = KafkaConfig(
        bootstrap_servers="own:9092",
        sasl_mechanism="PLAIN",
        sasl_username="orders",
        sasl_password="p",
        client_options={"connections_max_idle_ms": 1000},
    )
    source = KafkaExternalSource("printer", "orders-service", ExternalSourceConfig(topic="prints"), kafka=own)
    settings = source.consumer_settings()
    assert settings["bootstrap_servers"] == "own:9092"
    for key in ("sasl_mechanism", "sasl_plain_username", "security_protocol", "connections_max_idle_ms"):
        assert key not in settings
