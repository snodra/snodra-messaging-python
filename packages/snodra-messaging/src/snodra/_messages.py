"""Message types: the wire name, the version and an optional checked-in schema live on the class.

See https://snodra.damoreira.com/docs/library-authors/messages/ (Type names) and
https://snodra.damoreira.com/docs/library-authors/contracts/ (Versions, Overrides).
"""

import json
import os
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TypeVar

from snodra._errors import InvalidContract

T = TypeVar("T")

_ATTRIBUTE = "__snodra_type__"
_VERSION = "__snodra_version__"
_SCHEMA = "__snodra_schema__"

MAX_VERSION = 0xFFFFFFFF


def message_type(
    name: str,
    *,
    version: int = 1,
    schema: Mapping[str, Any] | str | os.PathLike[str] | None = None,
) -> Callable[[type[T]], type[T]]:
    """Declare the wire type name of a message class, for example ``orders.PlaceOrder``.

    The name is what the hub routes on. It belongs to the decorated class only: a subclass declares its own.

    ``version`` is a positive integer (1 by default) and is a promise about the schema of the type: a changed schema
    needs a new version. ``schema`` replaces the generated JSON Schema with a checked-in one, given as a dict or as the
    path of a JSON file (read when the contract is built, a relative path resolved against the working directory at
    this call); the library sends it as written.
    """
    if not isinstance(name, str):
        raise TypeError(f"a message type name is text, not {type(name).__name__}")
    if not name.strip():
        raise ValueError("a message type name must not be empty")
    if not isinstance(version, int) or isinstance(version, bool):
        raise TypeError(f"the version of message type '{name}' is an integer, not {type(version).__name__}")
    if not 1 <= version <= MAX_VERSION:
        raise InvalidContract(
            f"The version of message type '{name}' is {version}: a version is a positive integer up to {MAX_VERSION}"
        )
    override = _override(name, schema)

    def mark(cls: type[T]) -> type[T]:
        setattr(cls, _ATTRIBUTE, name)
        setattr(cls, _VERSION, version)
        setattr(cls, _SCHEMA, override)
        return cls

    return mark


def _override(name: str, schema: Mapping[str, Any] | str | os.PathLike[str] | None) -> bytes | Path | None:
    if schema is None:
        return None
    if isinstance(schema, Mapping):
        try:
            return json.dumps(dict(schema), separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
        except (TypeError, ValueError, UnicodeEncodeError) as e:
            raise InvalidContract(
                f"The schema override of message type '{name}' cannot be written as JSON: {e}"
            ) from None
    if isinstance(schema, str | os.PathLike):
        return Path(os.fspath(schema)).absolute()
    raise TypeError(
        f"the schema of message type '{name}' is a dict or the path of a JSON file, not {type(schema).__name__}"
    )


def declared_name(cls: type) -> str | None:
    """The wire type name the class itself declares with ``message_type``, or ``None``."""
    name = vars(cls).get(_ATTRIBUTE)
    return name if isinstance(name, str) else None


def type_name(message: object | type) -> str:
    """The wire type name of a message class or instance; ``TypeError`` for a class not marked ``message_type``."""
    cls = message if isinstance(message, type) else type(message)
    name = declared_name(cls)
    if name is None:
        raise TypeError(f"{cls.__qualname__} is not a message: declare its wire name with @snodra.message_type(...)")
    return name


def type_version(message: object | type) -> int:
    """The version of a message class or instance: the one its ``message_type`` declares, 1 for a class without one."""
    cls = message if isinstance(message, type) else type(message)
    version = vars(cls).get(_VERSION)
    return version if isinstance(version, int) else 1


def schema_override(message: object | type) -> bytes | Path | None:
    """The checked-in schema the class declares: the JSON bytes of a dict, the absolute path of a file, or ``None``."""
    cls = message if isinstance(message, type) else type(message)
    override = vars(cls).get(_SCHEMA)
    return override if isinstance(override, bytes | Path) else None
