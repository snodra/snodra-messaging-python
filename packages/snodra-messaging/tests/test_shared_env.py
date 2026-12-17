import pytest
from snodra import ConfigurationError
from snodra.env import Rename, duration, flag, integer, mapping, number, read_duration, refuse_old_names, value


def test_a_blank_value_is_unset() -> None:
    assert value({"A": "  x  "}, "A") == "x"
    assert value({"A": "   "}, "A") is None
    assert value({}, "A") is None


@pytest.mark.parametrize(
    ("text", "expected"),
    [("true", True), ("ON", True), ("Yes", True), ("1", True), ("false", False), ("Off", False), ("NO", False)],
)
def test_a_boolean_takes_every_shared_form_in_any_case(text: str, expected: bool) -> None:
    assert flag({"SNODRA_OUTBOX_ENABLED": text}, "SNODRA_OUTBOX_ENABLED") is expected


def test_a_blank_boolean_is_unset_and_garbage_is_refused_naming_the_variable() -> None:
    assert flag({"SNODRA_OUTBOX_ENABLED": " "}, "SNODRA_OUTBOX_ENABLED") is None
    with pytest.raises(ConfigurationError, match="SNODRA_OUTBOX_ENABLED"):
        flag({"SNODRA_OUTBOX_ENABLED": "maybe"}, "SNODRA_OUTBOX_ENABLED")


def test_an_integer_is_base_10_digits_within_its_bounds() -> None:
    assert integer({"N": "100"}, "N") == 100
    assert integer({"N": ""}, "N") is None
    for bad in ("-1", "+1", "1.5", "1e3", "x"):
        with pytest.raises(ConfigurationError, match="N"):
            integer({"N": bad}, "N")
    with pytest.raises(ConfigurationError, match="N"):
        integer({"N": "0"}, "N", minimum=1)
    with pytest.raises(ConfigurationError, match="N"):
        integer({"N": "11"}, "N", maximum=10)


def test_a_too_long_integer_is_refused_naming_the_variable_and_value() -> None:
    text = "9" * 5000
    with pytest.raises(ConfigurationError) as raised:
        integer({"N": text}, "N")
    assert "N is" in str(raised.value)
    assert text in str(raised.value)


@pytest.mark.parametrize(
    ("text", "expected"),
    [("2.0", 2.0), ("1e2", 100.0), ("+2", 2.0), (".5", 0.5), ("2.", 2.0), ("-1.5e-2", -0.015), ("0", 0.0)],
)
def test_a_number_is_a_decimal_number(text: str, expected: float) -> None:
    assert number({"N": text}, "N") == expected


def test_a_blank_number_is_unset_and_another_form_is_refused_naming_the_variable() -> None:
    assert number({"N": " "}, "N") is None
    for bad in ("1_0", "0x1p3", "0x10", "0b10", "nan", "NaN", "inf", "Infinity", "1e999", "two", "1,5"):
        with pytest.raises(ConfigurationError, match="N"):
            number({"N": bad}, "N")


@pytest.mark.parametrize(
    ("env", "seconds"),
    [
        ({"SNODRA_OUTBOX_LEASE_MS": "120000"}, 120.0),
        ({"SNODRA_OUTBOX_LEASE": "2m"}, 120.0),
        ({"SNODRA_OUTBOX_LEASE": "200ms"}, 0.2),
        ({"SNODRA_OUTBOX_LEASE": "5s"}, 5.0),
        ({"SNODRA_OUTBOX_LEASE": "1h"}, 3600.0),
        ({"SNODRA_OUTBOX_LEASE": "7d"}, 7 * 86400.0),
        ({"SNODRA_OUTBOX_LEASE": "250"}, 0.25),  # a bare integer is milliseconds
        ({"SNODRA_OUTBOX_LEASE_MS": "0"}, 0.0),
    ],
)
def test_a_duration_is_read_in_either_form(env: dict[str, str], seconds: float) -> None:
    assert duration(env, "SNODRA_OUTBOX_LEASE_MS") == seconds


def test_a_duration_set_in_both_forms_is_refused_naming_both_even_when_they_agree() -> None:
    env = {"SNODRA_OUTBOX_LEASE_MS": "120000", "SNODRA_OUTBOX_LEASE": "2m"}
    with pytest.raises(ConfigurationError, match="SNODRA_OUTBOX_LEASE_MS and SNODRA_OUTBOX_LEASE are both set"):
        duration(env, "SNODRA_OUTBOX_LEASE_MS")


@pytest.mark.parametrize(
    ("name", "text"),
    [
        ("SNODRA_OUTBOX_LEASE_MS", "200ms"),
        ("SNODRA_OUTBOX_LEASE_MS", "1.5"),
        ("SNODRA_OUTBOX_LEASE_MS", "-1"),
        ("SNODRA_OUTBOX_LEASE", "1.5s"),
        ("SNODRA_OUTBOX_LEASE", "PT5S"),
        ("SNODRA_OUTBOX_LEASE", "5 s"),
        ("SNODRA_OUTBOX_LEASE", "5w"),
        ("SNODRA_OUTBOX_LEASE", "s"),
    ],
)
def test_a_duration_in_another_form_is_refused_naming_the_variable(name: str, text: str) -> None:
    with pytest.raises(ConfigurationError, match=name):
        duration({name: text}, "SNODRA_OUTBOX_LEASE_MS")


def test_a_blank_duration_is_unset() -> None:
    assert duration({"SNODRA_OUTBOX_LEASE_MS": " ", "SNODRA_OUTBOX_LEASE": ""}, "SNODRA_OUTBOX_LEASE_MS") is None


def test_a_read_duration_carries_the_variable_actually_set_and_its_raw_text() -> None:
    ms = read_duration({"SNODRA_OUTBOX_LEASE_MS": " 200 "}, "SNODRA_OUTBOX_LEASE_MS")
    assert ms is not None
    assert (ms.seconds, ms.variable, ms.text) == (0.2, "SNODRA_OUTBOX_LEASE_MS", "200")
    unit = read_duration({"SNODRA_OUTBOX_LEASE": " 2m "}, "SNODRA_OUTBOX_LEASE_MS")
    assert unit is not None
    assert (unit.seconds, unit.variable, unit.text) == (120.0, "SNODRA_OUTBOX_LEASE", "2m")


@pytest.mark.parametrize(
    ("env", "variable", "text"),
    [
        ({"SNODRA_OUTBOX_LEASE_MS": "9" * 400}, "SNODRA_OUTBOX_LEASE_MS", "9" * 400),
        ({"SNODRA_OUTBOX_LEASE": "9" * 400}, "SNODRA_OUTBOX_LEASE", "9" * 400),
        ({"SNODRA_OUTBOX_LEASE": "9" * 400 + "s"}, "SNODRA_OUTBOX_LEASE", "9" * 400 + "s"),
        ({"SNODRA_OUTBOX_LEASE_MS": "9" * 5000}, "SNODRA_OUTBOX_LEASE_MS", "9" * 5000),
    ],
)
def test_a_too_large_duration_is_refused_naming_the_variable_and_value(
    env: dict[str, str], variable: str, text: str
) -> None:
    with pytest.raises(ConfigurationError) as raised:
        duration(env, "SNODRA_OUTBOX_LEASE_MS")
    assert variable in str(raised.value)
    assert text in str(raised.value)


def test_a_map_keeps_its_keys_case_and_trims() -> None:
    assert mapping("SNODRA_SERVER_PRIORITIES", "orders.PlaceOrder=5, orders.Cancel = 1 ,,a=b=c") == {
        "orders.PlaceOrder": "5",
        "orders.Cancel": "1",
        "a": "b=c",
    }
    for bad in ("zone", "=a"):
        with pytest.raises(ConfigurationError, match=f"SNODRA_SERVER_TAGS.*{bad}"):
            mapping("SNODRA_SERVER_TAGS", bad)


def test_an_old_name_is_refused_naming_its_replacement_whatever_the_new_one_holds() -> None:
    renames = (Rename("SNODRA_FORWARD_JWT", "SNODRA_SECURITY_FORWARD_JWT"),)
    refuse_old_names({"SNODRA_FORWARD_JWT": " "}, renames)  # blank: unset
    for env in (
        {"SNODRA_FORWARD_JWT": "false"},
        {"SNODRA_FORWARD_JWT": "false", "SNODRA_SECURITY_FORWARD_JWT": "false"},
    ):
        with pytest.raises(ConfigurationError, match=r"SNODRA_FORWARD_JWT.*use SNODRA_SECURITY_FORWARD_JWT"):
            refuse_old_names(env, renames)
