"""The JSON Schema of a message type, generated from its definition, and the hub's limits on a schema document.

The generator follows what :class:`snodra.JsonCodec` writes, field by field (``wire_name``, the hints
``typing.get_type_hints`` resolves), and refuses what it cannot describe, naming the type and the field.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (The generated schema, Local limit checks).
"""

import dataclasses
import datetime as dt
import enum
import json
import types
import typing
import uuid
from collections.abc import Iterable, Mapping
from typing import Any, NoReturn

from snodra._codec import RawJson, _has_model_protocol, _hints, wire_name
from snodra._errors import InvalidContract

DIALECT = "https://json-schema.org/draft/2020-12/schema"
MAX_SCHEMA_BYTES = 64 * 1024
MAX_SCHEMA_DEPTH = 100

_NONE_TYPE = type(None)
_NULL: dict[str, Any] = {"type": "null"}
_WHITESPACE = b" \t\r\n"


def schema_of(tp: Any, title: str) -> str:
    """The canonical JSON Schema document of ``tp``, titled ``title`` (the message type name, or
    ``<request type>.Response``).

    A top-level ``None`` is an empty object, ``X | None`` drops its nullability, a list keeps ``"type":"array"``, and
    ``RawJson`` or ``Any`` is just ``$schema`` and ``title``.

    Raises :class:`InvalidContract` naming the type and the field when ``tp`` is recursive or uses anything outside the
    supported subset.
    """
    generator = _Generator(title)
    try:
        return _text(_document(title, generator.top(tp, [])))
    except RecursionError:
        generator.too_deep([])


def subscription_schema_of(initial: Any, update: Any, title: str) -> str:
    """The canonical response document of a subscription query: an object whose ``$defs`` hold the nested schemas
    ``initial`` and ``update``, never null."""
    generator = _Generator(title)
    try:
        defs = {"initial": generator.top(initial, ["initial"]), "update": generator.top(update, ["update"])}
        return _text(_document(title, {"type": "object", "$defs": defs}))
    except RecursionError:
        generator.too_deep([])


def _document(title: str, body: dict[str, Any]) -> dict[str, Any]:
    return {"$schema": DIALECT, "title": title, **body}


def _text(document: dict[str, Any]) -> str:
    return json.dumps(document, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)


def _written(value: Any) -> int:
    """The bytes ``value`` takes in a document as it is written (``_text``): compact, UTF-8, not escaped to ASCII."""
    return len(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))


def _describe(hint: Any) -> str:
    if isinstance(hint, type):
        return hint.__qualname__ if hint.__module__ == "builtins" else f"{hint.__module__}.{hint.__qualname__}"
    return repr(hint)


class _Generator:
    def __init__(self, title: str) -> None:
        self._title = title
        self._stack: list[type] = []
        self._level = 0
        self._size = 0

    def too_deep(self, path: list[str]) -> NoReturn:
        self._refuse(path, "is nested too deeply or expands without end: the document would be over the hub's limits")

    def _spend(self, path: list[str], size: int) -> None:
        """A lower bound of the bytes the document will take, counted as written (never above its final size): the
        generator stops there instead of building a huge document. Only the final check is exact."""
        self._size += size
        if self._size > MAX_SCHEMA_BYTES:
            self._refuse(
                path, f"expands past the limit of {MAX_SCHEMA_BYTES} bytes (64 KiB) while the schema is generated"
            )

    def _refuse(self, path: list[str], reason: str) -> NoReturn:
        subject = f"field '{'.'.join(path)}'" if path else "the message type"
        raise InvalidContract(
            f"Cannot generate a JSON Schema for message type '{self._title}': {subject} {reason}. "
            "Describe it with a checked-in JSON Schema: @message_type(..., schema=...)."
        )

    def top(self, hint: Any, path: list[str]) -> dict[str, Any]:
        inner, _ = self.split(hint, path)
        if inner is None or inner is _NONE_TYPE:
            return {"type": "object"}
        return self._inner(inner, path)

    def split(self, hint: Any, path: list[str]) -> tuple[Any, bool]:
        """The type without its aliases and its ``| None``, and whether it was nullable."""
        while isinstance(hint, typing.TypeAliasType):
            hint = hint.__value__
        if typing.get_origin(hint) in (typing.Union, types.UnionType):
            args = typing.get_args(hint)
            arms = [a for a in args if a is not _NONE_TYPE]
            if len(arms) != 1:
                self._refuse(
                    path,
                    f"is the union {hint!r}, which has no schema in the supported subset: "
                    "only a single type or an optional one is described",
                )
            inner, nullable = self.split(arms[0], path)
            return inner, nullable or len(arms) < len(args)
        return hint, False

    def field(self, hint: Any, path: list[str]) -> dict[str, Any]:
        inner, nullable = self.split(hint, path)
        self._level += 1
        try:
            if self._level > MAX_SCHEMA_DEPTH:
                self.too_deep(path)
            schema = self._inner(inner, path)
        finally:
            self._level -= 1
        return {"anyOf": [schema, _NULL]} if nullable else schema

    def _inner(self, hint: Any, path: list[str]) -> dict[str, Any]:
        schema = self._shape(hint, path)
        if "properties" not in schema and "items" not in schema and "additionalProperties" not in schema:
            self._spend(path, _written(schema))
        return schema

    def _shape(self, hint: Any, path: list[str]) -> dict[str, Any]:
        if hint is typing.Any or hint is object:
            return {}
        if hint is None or hint is _NONE_TYPE:
            return dict(_NULL)
        origin = typing.get_origin(hint)
        if origin is list or hint is list:
            return self._array(hint, path, unique=False)
        if origin in (set, frozenset) or hint in (set, frozenset):
            return self._array(hint, path, unique=True)
        if origin is tuple or hint is tuple:
            args = typing.get_args(hint)
            if args and not (len(args) == 2 and args[1] is Ellipsis):
                self._refuse(path, f"has the type {hint!r}: a tuple is described as tuple[X, ...] only")
            return self._array(hint, path, unique=False)
        if origin is dict or hint is dict:
            args = typing.get_args(hint) or (str, typing.Any)
            if args[0] is not str:
                self._refuse(path, f"has a map with keys of type {_describe(args[0])}; maps must have string keys")
            return {"type": "object", "additionalProperties": self.field(args[1], path)}
        if not isinstance(hint, type):
            if isinstance(origin, type) and issubclass(origin, Mapping | Iterable):
                self._refuse(path, f"has the collection type {hint!r}; use list, set or dict[str, X]")
            self._refuse(path, f"has the type {hint!r}, which is outside the supported field types")
        return self._class(hint, path)

    def _array(self, hint: Any, path: list[str], *, unique: bool) -> dict[str, Any]:
        args = typing.get_args(hint)
        item = args[0] if args else typing.Any
        schema: dict[str, Any] = {"type": "array", "items": self.field(item, path)}
        if unique:
            schema["uniqueItems"] = True
        return schema

    def _class(self, hint: type, path: list[str]) -> dict[str, Any]:
        if issubclass(hint, RawJson):
            return {}
        if hint is bool:
            return {"type": "boolean"}
        if hint is int:
            return {"type": "integer"}
        if hint is float:
            return {"type": "number"}
        if hint is str:
            return {"type": "string"}
        if hint is bytes:
            return {"type": "string", "contentEncoding": "base64"}
        if issubclass(hint, enum.Enum):
            return self._enum(hint, path)
        if hint is dt.datetime:
            return {"type": "string", "format": "date-time"}
        if hint is uuid.UUID:
            return {"type": "string", "format": "uuid"}
        if issubclass(hint, dt.date | dt.time | dt.timedelta):
            self._refuse(
                path,
                f"has the time type {_describe(hint)}, which has no schema in the supported subset "
                "(durations, dates and times without a zone are refused; use datetime with a time zone)",
            )
        if _has_model_protocol(hint) or callable(getattr(hint, "model_json_schema", None)):
            self._refuse(
                path,
                f"is the model {_describe(hint)}, whose JSON Schema is not generated: a model writes its own form "
                "(aliases, defaults, validators), which differs from the document described here",
            )
        if dataclasses.is_dataclass(hint):
            return self._object(hint, path)
        if issubclass(hint, Mapping | Iterable):
            self._refuse(path, f"has the collection type {_describe(hint)}; use list, set or dict[str, X]")
        self._refuse(
            path,
            f"has the type {_describe(hint)}, which is outside the supported field types: "
            "use a dataclass, a model or RawJson",
        )

    def _enum(self, hint: type[enum.Enum], path: list[str]) -> dict[str, Any]:
        values: list[str] = []
        for name, member in hint.__members__.items():
            if type(member.value) is not str:
                self._refuse(
                    path,
                    f"has the enum {_describe(hint)}, whose member {name} has the value {member.value!r}: "
                    "an enum is described only when every value is a string",
                )
            if member.value in values:
                self._refuse(
                    path,
                    f"has the enum {_describe(hint)}, whose member {name} repeats the value {member.value!r}: "
                    "the values of an enum are described only when they are unique",
                )
            values.append(member.value)
        return {"type": "string", "enum": values}

    def _object(self, cls: type, path: list[str]) -> dict[str, Any]:
        if cls in self._stack:
            self._refuse(
                path, f"is recursive: {_describe(cls)} contains itself, and a recursive type has no finite schema"
            )
        try:
            hints = _hints(cls)
        except TypeError as e:
            self._refuse(path, f"has the type {_describe(cls)}, whose field types cannot be resolved ({e})")
        keys: dict[str, str] = {}
        for f in dataclasses.fields(cls):
            key = wire_name(f)
            if key in keys:
                self._refuse(
                    path,
                    f"has the type {_describe(cls)}, whose fields '{keys[key]}' and '{f.name}' "
                    f"are both JSON key '{key}'",
                )
            keys[key] = f.name
        self._stack.append(cls)
        try:
            properties: dict[str, Any] = {}
            required: list[str] = []
            for f in dataclasses.fields(cls):
                key = wire_name(f)
                inner = [*path, f.name]
                self._spend(inner, _written(key) + 1 + (1 if properties else 0))
                properties[key] = self.field(hints[f.name], inner)
                nullable = self.split(hints[f.name], inner)[1]
                has_default = f.default is not dataclasses.MISSING or f.default_factory is not dataclasses.MISSING
                if not (nullable or has_default):
                    required.append(key)
        finally:
            self._stack.pop()
        schema: dict[str, Any] = {"type": "object"}
        if properties:
            schema["properties"] = properties
        if required:
            schema["required"] = sorted(required)
        return schema


# ---- canonical form and limits ------------------------------------------------------------------------------------


class _Number:
    """A number as it was written, so the canonical form does not rewrite ``1e2`` or ``1.50``."""

    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text


def _no_constant(name: str) -> Any:
    raise ValueError(f"{name} is not JSON")


def _no_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, value in pairs:
        if key in out:
            raise ValueError(f"the key {json.dumps(key, ensure_ascii=False)} is repeated in an object")
        out[key] = value
    return out


def _strict(text: str, *, numbers: bool = False) -> Any:
    """One JSON value, with no content after it and no repeated key; ``ValueError`` otherwise."""
    try:
        return json.loads(
            text,
            object_pairs_hook=_no_duplicates,
            parse_constant=_no_constant,
            parse_int=_Number if numbers else None,
            parse_float=_Number if numbers else None,
        )
    except RecursionError:
        raise ValueError("the document is nested too deeply") from None


def canonical(document: str) -> str:
    """The comparison form of a JSON document: every object's keys sorted by code point, no whitespace between tokens.

    Number text and string content are kept as written (``1.50``, ``1e2`` and ``-0.0`` stay), so this is not the hub's
    canonical form for numbers that are not in shortest form. It serves the documents the generator writes and
    comparisons in tests; a schema an override supplies is sent as written and never passes through it.

    Raises ``ValueError`` when ``document`` is not exactly one JSON value or repeats an object key.
    """
    out: list[str] = []
    try:
        _write(_strict(document, numbers=True), out)
    except RecursionError:
        raise ValueError("the document is nested too deeply") from None
    return "".join(out)


def _write(value: Any, out: list[str]) -> None:
    if isinstance(value, dict):
        out.append("{")
        for index, key in enumerate(sorted(value)):
            if index:
                out.append(",")
            out.append(json.dumps(key, ensure_ascii=False))
            out.append(":")
            _write(value[key], out)
        out.append("}")
    elif isinstance(value, list):
        out.append("[")
        for index, element in enumerate(value):
            if index:
                out.append(",")
            _write(element, out)
        out.append("]")
    elif isinstance(value, _Number):
        out.append(value.text)
    else:
        out.append(json.dumps(value, ensure_ascii=False))


def check_limits(type_name: str, schema: bytes | str, *, source: str | None = None) -> None:
    """Checks the schema document of the message type ``type_name`` against the hub's limits, on its raw bytes.

    In order: no byte order mark, strict UTF-8, at most 64 KiB, an object at the top level, at most 100 levels (the
    root object is level 1; only ``{`` and ``[`` outside strings count), then one JSON value with no trailing content
    and no repeated key. ``source`` names where an override comes from (a file path) in the message.

    Raises :class:`InvalidContract` naming the type.
    """
    where = f" ({source})" if source else ""
    subject = f"The JSON Schema of '{type_name}'{where}"
    if isinstance(schema, str):
        try:
            data = schema.encode("utf-8")
        except UnicodeEncodeError:
            raise InvalidContract(f"{subject} is not valid UTF-8") from None
    else:
        data = schema
    if data.startswith(b"\xef\xbb\xbf"):
        raise InvalidContract(f"{subject} starts with a byte order mark; save it as UTF-8 without one")
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        raise InvalidContract(f"{subject} is not valid UTF-8") from None
    if len(data) > MAX_SCHEMA_BYTES:
        raise InvalidContract(f"{subject} is {len(data)} bytes, over the limit of {MAX_SCHEMA_BYTES} bytes (64 KiB)")
    if data.lstrip(_WHITESPACE)[:1] != b"{":
        raise InvalidContract(f"{subject} must be a JSON object")
    deepest = _depth(text)
    if deepest > MAX_SCHEMA_DEPTH:
        raise InvalidContract(f"{subject} is nested {deepest} levels deep, over the limit of {MAX_SCHEMA_DEPTH} levels")
    try:
        _strict(text)
    except ValueError as e:
        raise InvalidContract(f"{subject} is not one valid JSON object: {e}") from None


def _depth(text: str) -> int:
    depth = deepest = 0
    in_string = escaped = False
    for c in text:
        if in_string:
            if escaped:
                escaped = False
            elif c == "\\":
                escaped = True
            elif c == '"':
                in_string = False
        elif c == '"':
            in_string = True
        elif c in "{[":
            depth += 1
            deepest = max(deepest, depth)
        elif c in "}]" and depth > 0:
            depth -= 1
    return deepest
