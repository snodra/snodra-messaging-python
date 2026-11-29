"""Message types: the wire name, the version and an optional checked-in schema live on the class.

See https://snodra.damoreira.com/docs/library-authors/messages/ (Type names) and
https://snodra.damoreira.com/docs/library-authors/contracts/ (Versions, Overrides).
"""

import json
import os
import sys
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any, TypeVar

from snodra._errors import InvalidContract

T = TypeVar("T")

_ATTRIBUTE = "__snodra_type__"
_VERSION = "__snodra_version__"
_SCHEMA = "__snodra_schema__"
_RESPONSE_SCHEMA = "__snodra_response_schema__"

MAX_VERSION = 0xFFFFFFFF


def message_type(
    name: str,
    *,
    version: int = 1,
    schema: Mapping[str, Any] | str | os.PathLike[str] | None = None,
    response_schema: Mapping[str, Any] | str | os.PathLike[str] | None = None,
) -> Callable[[type[T]], type[T]]:
    """Declare the wire type name of a message class, for example ``orders.PlaceOrder``.

    The name is what the hub routes on. It belongs to the decorated class only: a subclass declares its own.

    ``version`` is a positive integer (1 by default) and is a promise about the schema of the type: a changed schema
    needs a new version. ``schema`` replaces the generated JSON Schema of this type with a checked-in one, given as a
    dict or as the path of a JSON file; the library sends it as written. A relative path is read from the directory of
    the module that defines the class.

    ``response_schema`` is the same kind of override for the whole response document of a request type, whenever that
    document is titled ``<name>.Response``: a handler that answers with nothing, with a type that has no
    ``message_type`` name (a plain dataclass, a list), and every subscription (whose response holds the initial and the
    update type together). A request whose reply (or item) type has its own ``message_type`` name must not declare
    ``response_schema``: that type's own ``schema`` or its generated schema describes the response, and an override is
    never silently ignored, so the combination is refused when the contract is built. So is a ``schema`` on the initial
    or update type of a subscription, which would only describe a nested part.

    ``schema`` applies to a message type and to nothing nested in another: a class used as a field type, a list item or
    a map value is generated from its definition even when it declares ``schema``.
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
    override = _override(name, "schema", schema)
    response_override = _override(name, "response_schema", response_schema)

    def mark(cls: type[T]) -> type[T]:
        setattr(cls, _ATTRIBUTE, name)
        setattr(cls, _VERSION, version)
        setattr(cls, _SCHEMA, _located(cls, override))
        setattr(cls, _RESPONSE_SCHEMA, _located(cls, response_override))
        return cls

    return mark


def _override(
    name: str, argument: str, schema: Mapping[str, Any] | str | os.PathLike[str] | None
) -> bytes | Path | None:
    if schema is None:
        return None
    if isinstance(schema, Mapping):
        label = f"The {argument} override of message type '{name}'"
        try:
            _check_keys(label, schema, "")
            return json.dumps(dict(schema), separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")
        except RecursionError:
            raise InvalidContract(f"{label} is nested too deeply or refers to itself") from None
        except (TypeError, ValueError, UnicodeEncodeError) as e:
            raise InvalidContract(f"{label} cannot be written as JSON: {e}") from None
    if isinstance(schema, str | os.PathLike):
        return Path(os.fspath(schema))
    raise TypeError(
        f"{argument} of message type '{name}' is a dict or the path of a JSON file, not {type(schema).__name__}"
    )


def _check_keys(label: str, value: object, path: str) -> None:
    """A dict override is written once as JSON, which turns a key that is not text into text: refuse it instead."""
    if isinstance(value, Mapping):
        for key, item in value.items():
            if not isinstance(key, str):
                raise InvalidContract(
                    f"{label} has the key {key!r} ({type(key).__name__}) at {path or 'the top level'}: "
                    "a JSON object has text keys"
                )
            _check_keys(label, item, f"{path}.{key}" if path else key)
    elif isinstance(value, list | tuple):
        for index, item in enumerate(value):
            _check_keys(label, item, f"{path}[{index}]")


def _located(cls: type, override: bytes | Path | None) -> bytes | Path | None:
    """A relative path is read from the directory of the module that defines the class, wherever the app runs."""
    if not isinstance(override, Path) or override.is_absolute():
        return override
    file = getattr(sys.modules.get(cls.__module__), "__file__", None)
    base = Path(file).resolve().parent if file else Path.cwd()
    return Path(os.path.normpath(base / override))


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


def response_schema_override(message: object | type) -> bytes | Path | None:
    """The checked-in schema of the whole response document a request class declares with ``response_schema``."""
    cls = message if isinstance(message, type) else type(message)
    override = vars(cls).get(_RESPONSE_SCHEMA)
    return override if isinstance(override, bytes | Path) else None
