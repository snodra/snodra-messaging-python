"""The contracts a ``Register`` declares: one per handled command or query type and one per consumed event type.

Built once, in :meth:`snodra.App.start` before any connection is made, so a schema that cannot be generated or breaks
the hub's limits, a version below 1 or two handlers of one event type that disagree fail the start naming the type.

See https://snodra.damoreira.com/docs/library-authors/contracts/ (The contract of a handled type, Event
contracts).
"""

from __future__ import annotations

import dataclasses
import typing
from typing import Any

from snodra._contracts import Document, payload_document, response_document
from snodra._errors import InvalidContract
from snodra._events import EventRegistry
from snodra._hubpb import hub_pb2
from snodra._messages import declared_name, response_schema_override, type_name
from snodra._registry import Handler, Registry, response_type
from snodra._saga import COMMAND_FAILED_TYPE, SagaModel
from snodra._schema import canonical

Declared = tuple[list[hub_pb2.MessageContract], list[hub_pb2.EventContract]]


def declare(registry: Registry, events: EventRegistry, sagas: SagaModel) -> Declared:
    """The ``Register.contracts`` (sorted by type) and ``Register.event_contracts`` (sorted by type) of an app.

    Raises :class:`InvalidContract` naming the handler and the type for a schema the library cannot describe or that is
    over the hub's limits, a ``response_schema`` that no request type uses, and two handlers of one event type that
    declare another version or another schema.
    """
    handlers = registry.handlers()
    requests = {handler.message for handler in handlers}
    reached = _Reached(requests)
    messages = [_message_contract(handler, reached) for handler in handlers]
    consumers = _event_consumers(events, sagas)
    for type_, group in consumers.items():
        for label, cls in group:
            reached.walk(cls, f"the event '{type_}' consumed by {label}")
    return messages, _event_contracts(consumers)


def _message_contract(handler: Handler, reached: _Reached) -> hub_pb2.MessageContract:
    response = response_type(handler)
    reached.walk(handler.message, f"the request of handler {handler.label}")
    reached.walk(response, f"the response of handler {handler.label}")
    if handler.update is not None:
        reached.walk(handler.update, f"the updates of handler {handler.label}")
    try:
        payload = payload_document(handler.message)
        answer = response_document(handler.message, response, update=handler.update)
    except InvalidContract as e:
        raise InvalidContract(f"Handler {handler.label} for '{handler.type}': {e}") from None
    return hub_pb2.MessageContract(
        type=handler.type,
        kind=hub_pb2.CONTRACT_KIND_COMMAND if handler.kind == "command" else hub_pb2.CONTRACT_KIND_QUERY,
        shared=handler.shared,
        subscription=handler.subscription,
        payload_version=payload.version,
        response_version=answer.version,
        payload_schema=payload.schema,
        response_schema=answer.schema,
        schema_override=payload.override or answer.override,
    )


def _event_consumers(events: EventRegistry, sagas: SagaModel) -> dict[str, list[tuple[str, type]]]:
    """Every consumer of an event type, as ``(label, class it decodes to)``: the handlers of every processor and the
    handlers of every saga. The notice a saga gets when a command it sent failed is dispatched inside the instance and
    never published: the hub has nothing to catalogue for it, so it has no contract."""
    consumers: dict[str, list[tuple[str, type]]] = {}
    for processor in events.processors():
        for type_ in events.types(processor):
            if type_ == COMMAND_FAILED_TYPE:
                continue
            for handler in events.handlers(processor, type_):
                consumers.setdefault(type_, []).append((handler.label, handler.message))
    for definition in sagas.definitions():
        for binding in definition.events:
            if binding.event_type == COMMAND_FAILED_TYPE:
                continue
            consumers.setdefault(binding.event_type, []).append((f"saga handler {binding.label}", binding.message))
    return consumers


def _event_contracts(consumers: dict[str, list[tuple[str, type]]]) -> list[hub_pb2.EventContract]:
    contracts: list[hub_pb2.EventContract] = []
    documents: dict[type, Document] = {}
    for type_ in sorted(consumers):
        group = consumers[type_]
        first_label, first_cls = group[0]
        first = _event_document(documents, first_label, first_cls)
        for label, cls in group[1:]:
            other = _event_document(documents, label, cls)
            if other.version != first.version or canonical(other.schema.decode()) != canonical(first.schema.decode()):
                what = "different versions" if other.version != first.version else "different schemas"
                raise InvalidContract(
                    f"The event type '{type_}' is consumed by {first_label} (version {first.version}) and {label} "
                    f"(version {other.version}) with {what}: every handler of one event type must declare the same "
                    "version and schema"
                )
        contracts.append(
            hub_pb2.EventContract(
                type=type_,
                payload_version=first.version,
                payload_schema=first.schema,
                schema_override=any(documents[cls].override for _, cls in group),
            )
        )
    return contracts


def _event_document(documents: dict[type, Document], label: str, cls: type) -> Document:
    if cls not in documents:
        try:
            documents[cls] = payload_document(cls)
        except InvalidContract as e:
            raise InvalidContract(f"Event handler {label} for '{type_name(cls)}': {e}") from None
    return documents[cls]


class _Reached:
    """The classes a handler or an event touches, and the check that a ``response_schema`` sits on a request type only:
    it describes the response of the requests of that type, so on a reply type, an event or any other class it would
    never be used, and an override is never silently ignored."""

    def __init__(self, requests: set[type]) -> None:
        self._requests = requests
        self._seen: set[type] = set()

    def add(self, cls: type, how: str) -> None:
        if cls in self._requests or response_schema_override(cls) is None:
            return
        name = declared_name(cls)
        called = f"message type '{name}' ({cls.__qualname__})" if name is not None else cls.__qualname__
        raise InvalidContract(
            f"The {called} declares response_schema, but is not the request type of any command or query handler of "
            f"this app: it is {how}, so its response_schema would never be used. Remove response_schema from it, or "
            "declare it on the request type whose response it describes."
        )

    def walk(self, tp: Any, how: str) -> None:
        """Checks every class ``tp`` names: the type itself, what it holds (list items, map values, optional arms) and
        the fields of a dataclass, however deep. It does not enter a Pydantic model (nor any class that is not a
        dataclass): the schema generator refuses a model, which needs an override anyway, so its fields are never
        reached."""
        while isinstance(tp, typing.TypeAliasType):
            tp = tp.__value__
        if typing.get_origin(tp) is not None:
            for arg in typing.get_args(tp):
                self.walk(arg, how)
            return
        if not isinstance(tp, type) or tp in self._seen:
            return
        self._seen.add(tp)
        self.add(tp, how)
        if dataclasses.is_dataclass(tp):
            try:
                hints = typing.get_type_hints(tp)
            except Exception:
                return  # the schema generator names a type whose fields cannot be read
            for hint in hints.values():
                self.walk(hint, how)
