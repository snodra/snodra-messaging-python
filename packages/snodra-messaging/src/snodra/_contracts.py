"""The contract documents of a message type: its version and the JSON Schema of its payload and of its response.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (The contract of a handled type, Titles and versions).
"""

import dataclasses
import types
import typing
from pathlib import Path
from typing import Any

from snodra._errors import InvalidContract
from snodra._messages import declared_name, schema_override, type_name, type_version
from snodra._schema import check_limits, schema_of, subscription_schema_of


@dataclasses.dataclass(frozen=True, slots=True)
class Document:
    """One side of a contract: the version, the schema bytes as they are sent, and whether a checked-in schema
    supplied them."""

    version: int
    schema: bytes
    override: bool


def payload_document(cls: type) -> Document:
    """The payload document of the request type ``cls``: its version and its schema, generated unless ``cls`` declares
    an override. Raises :class:`InvalidContract` naming the type, before anything connects."""
    return _document_of(cls)


def response_document(request_cls: type, response_tp: Any, *, update: Any = None) -> Document:
    """The response document of a handler of ``request_cls`` whose answer is ``response_tp``.

    - A reply (or item) type with a ``message_type`` name is titled with its own name and carries its own version, and
      its override.
    - Any other reply type (``None``, a list, a plain dataclass) is titled ``<request type>.Response``, version 1.
    - A subscription (``update`` given, ``type(None)`` for an update without content) is
      ``{"$schema","title","type":"object","$defs":{"initial":I,"update":U}}``, titled ``<request type>.Response``, at
      the version of the initial type (``response_tp``; 1 when it is a list or has no name).
    """
    title = f"{type_name(request_cls)}.Response"
    named = _named(response_tp)
    if update is not None:
        version = type_version(named) if named is not None else 1
        return _generated(title, version, subscription_schema_of(response_tp, update, title))
    if named is not None:
        return _document_of(named, response_tp)
    return _generated(title, 1, schema_of(response_tp, title))


def _named(tp: Any) -> type | None:
    """The class with a ``message_type`` name that ``tp`` is, or an optional of."""
    while isinstance(tp, typing.TypeAliasType):
        tp = tp.__value__
    if typing.get_origin(tp) in (typing.Union, types.UnionType):
        arms = [a for a in typing.get_args(tp) if a is not type(None)]
        return _named(arms[0]) if len(arms) == 1 else None
    if isinstance(tp, type) and declared_name(tp) is not None:
        return tp
    return None


def _document_of(cls: type, tp: Any = None) -> Document:
    name = type_name(cls)
    version = type_version(cls)
    override = schema_override(cls)
    if override is None:
        return _generated(name, version, schema_of(cls if tp is None else tp, name))
    if isinstance(override, Path):
        try:
            data = override.read_bytes()
        except OSError as e:
            raise InvalidContract(
                f"The schema override of message type '{name}' cannot be read from {override}: {e.strerror or e}"
            ) from None
        check_limits(name, data, source=f"override {override}")
        return Document(version, data, True)
    check_limits(name, override, source="override")
    return Document(version, override, True)


def _generated(title: str, version: int, schema: str) -> Document:
    check_limits(title, schema)
    return Document(version, schema.encode("utf-8"), False)
