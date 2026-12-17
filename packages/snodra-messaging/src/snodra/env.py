"""The shared ``SNODRA_*`` variables, read the way every Snodra library reads them
(https://snodra.damoreira.com/docs/library-authors/configuration/). :meth:`snodra.Settings.from_env` and every add-on's
``from_env`` use it, so a value means the same in each; a third-party add-on may use it too.

- A variable whose value is empty or only white space is unset.
- A boolean is ``true``/``false``, ``on``/``off``, ``yes``/``no`` or ``1``/``0``, in any case.
- A number is a decimal number: an optional sign, digits with an optional fraction and an optional exponent (no hex,
  binary, underscores, ``NaN`` or ``inf``).
- A duration is ``<NAME>_MS`` (a whole number of milliseconds) or its unit form ``<NAME>`` (an integer and ``ms``,
  ``s``, ``m``, ``h`` or ``d``; a bare integer is milliseconds). Both set is refused naming both, even when they agree.
  In code a duration is float seconds.
- A map is ``key=value,key=value``: each entry split at its first ``=``, keys and values trimmed, empty entries
  skipped, keys keeping their case.
- An old name is refused naming its replacement, whatever the new name holds.

Every refusal is a :class:`~snodra.ConfigurationError` naming the variable, and never the value of a secret.
"""

from __future__ import annotations

import math
import re
from collections.abc import Iterable, Mapping
from typing import Final, NamedTuple

from snodra._errors import ConfigurationError

__all__ = [
    "Duration",
    "Rename",
    "duration",
    "flag",
    "integer",
    "mapping",
    "number",
    "parse_flag",
    "read_duration",
    "refuse_old_names",
    "unit_form",
    "value",
]

_TRUE: Final = frozenset({"true", "on", "yes", "1"})
_FALSE: Final = frozenset({"false", "off", "no", "0"})
_UNITS: Final = {"": 0.001, "ms": 0.001, "s": 1.0, "m": 60.0, "h": 3600.0, "d": 86400.0}
_UNIT_DURATION: Final = re.compile(r"([0-9]+)(ms|s|m|h|d)?")
_DIGITS: Final = re.compile(r"[0-9]+")
_DECIMAL: Final = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


class Rename(NamedTuple):
    """An old variable and the one that replaced it."""

    old: str
    new: str


class Duration(NamedTuple):
    """A duration read from the environment: its seconds, the variable actually set and its raw text."""

    seconds: float
    variable: str
    text: str


def value(env: Mapping[str, str], name: str) -> str | None:
    """The variable ``name`` trimmed; None when it is not set or blank."""
    text = env.get(name, "").strip()
    return text or None


def parse_flag(name: str, text: str) -> bool:
    """``text``, a value of the boolean variable ``name``."""
    lowered = text.strip().lower()
    if lowered in _TRUE:
        return True
    if lowered in _FALSE:
        return False
    raise ConfigurationError(f"{name} is {text!r}: not a boolean (true/false, on/off, yes/no, 1/0)")


def flag(env: Mapping[str, str], name: str) -> bool | None:
    """The boolean variable ``name``; None when it is unset."""
    text = value(env, name)
    return None if text is None else parse_flag(name, text)


def integer(env: Mapping[str, str], name: str, *, minimum: int = 0, maximum: int | None = None) -> int | None:
    """The variable ``name`` as a base-10 integer (digits only) from ``minimum`` to ``maximum``; None when unset."""
    text = value(env, name)
    if text is None:
        return None
    if not _DIGITS.fullmatch(text):
        raise ConfigurationError(f"{name} is {text!r}: not a whole number")
    try:
        n = int(text)
    except (OverflowError, ValueError):
        raise ConfigurationError(f"{name} is {text!r}: too large") from None
    if n < minimum or (maximum is not None and n > maximum):
        bound = f"from {minimum} to {maximum}" if maximum is not None else f"at least {minimum}"
        raise ConfigurationError(f"{name} must be {bound}, got {n}")
    return n


def number(env: Mapping[str, str], name: str) -> float | None:
    """The variable ``name`` as a decimal number (optional sign, fraction and exponent; no hex, binary,
    underscores, NaN or infinity), None when unset."""
    text = value(env, name)
    if text is None:
        return None
    if _DECIMAL.fullmatch(text) is None:
        raise ConfigurationError(f"{name} is {text!r}: not a decimal number")
    n = float(text)
    if not math.isfinite(n):
        raise ConfigurationError(f"{name} is {text!r}: not a finite decimal number")
    return n


def unit_form(ms_name: str) -> str:
    """The unit form of a duration's canonical ``_MS`` name: the name without ``_MS``."""
    return ms_name.removesuffix("_MS")


def read_duration(env: Mapping[str, str], ms_name: str) -> Duration | None:
    """The duration of the row whose canonical name is ``ms_name`` (ending ``_MS``), read from it or from its unit
    form; None when neither is set. Carries the variable actually set and its raw text, so a caller's refusal names
    and quotes what the service configured."""
    unit_name = unit_form(ms_name)
    ms, unit = value(env, ms_name), value(env, unit_name)
    if ms is not None and unit is not None:
        raise ConfigurationError(f"{ms_name} and {unit_name} are both set: a duration is set once, in one of its forms")
    if ms is not None:
        if not _DIGITS.fullmatch(ms):
            raise ConfigurationError(
                f"{ms_name} is {ms!r}: not a whole number of milliseconds (the unit form is {unit_name})"
            )
        try:
            seconds = int(ms) / 1000
        except (OverflowError, ValueError):
            raise ConfigurationError(f"{ms_name} is {ms!r}: too large") from None
        return Duration(seconds, ms_name, ms)
    if unit is not None:
        match = _UNIT_DURATION.fullmatch(unit)
        if match is None:
            raise ConfigurationError(
                f"{unit_name} is {unit!r}: not a duration: an integer with ms, s, m, h or d (a bare integer is "
                "milliseconds)"
            )
        raw_n, suffix = match.group(1), match.group(2) or ""
        try:
            n = int(raw_n)
            seconds = n / 1000 if suffix in ("", "ms") else n * _UNITS[suffix]
        except (OverflowError, ValueError):
            raise ConfigurationError(f"{unit_name} is {unit!r}: too large") from None
        return Duration(seconds, unit_name, unit)
    return None


def duration(env: Mapping[str, str], ms_name: str) -> float | None:
    """The duration, in seconds, of the row whose canonical name is ``ms_name`` (ending ``_MS``), read from it or from
    its unit form; None when neither is set."""
    found = read_duration(env, ms_name)
    return None if found is None else found.seconds


def mapping(name: str, text: str) -> dict[str, str]:
    """``text``, a ``key=value,key=value`` value of the variable ``name``."""
    out: dict[str, str] = {}
    for entry in text.split(","):
        entry = entry.strip()
        if not entry:
            continue
        key, separator, item = entry.partition("=")
        key = key.strip()
        if not separator or not key:
            raise ConfigurationError(f"{name}: entry {entry!r} is not key=value")
        out[key] = item.strip()
    return out


def refuse_old_names(env: Mapping[str, str], renames: Iterable[Rename]) -> None:
    """Refuses every old name that is set (not blank), naming each and its replacement in one error."""
    found = [f"{old} is no longer read, use {new}" for old, new in renames if value(env, old) is not None]
    if found:
        raise ConfigurationError("; ".join(found))
