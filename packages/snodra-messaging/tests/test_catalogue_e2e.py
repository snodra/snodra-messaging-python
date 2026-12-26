"""The schema catalogue end to end: this library's ``Register`` (the contracts it generates) against the real hub
image, which keeps its catalogue on.

Two services of one type at ``(1,1)`` and ``(2,2)`` route exactly, ``Catalog.List`` shows what they declared, a changed
schema at the same version is refused with the hub's own text, an event consumer's contract is declared and listed, and
a request for a version nobody serves is ``NO_HANDLER`` naming the live ones.

Docker is required (the hub is ``snodra/snodra-server:<SNODRA_SERVER_VERSION>``, 0.10.0 by default); a machine without
it skips these tests, and CI (``CI`` set) fails them instead, so the job cannot pass without running them.
"""

import asyncio
import contextlib
import json
import os
import socket
import time
import urllib.request
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass
from typing import Any

import grpc
import pytest
from helpers import eventually, new_app
from snodra import App, ErrorCode, HubError, MemoryEventStore, MemoryStore, current_message, message_type
from snodra._hubpb import hub_pb2, hub_pb2_grpc
from snodra._schema import canonical, schema_of

HUB_IMAGE = f"snodra/snodra-server:{os.environ.get('SNODRA_SERVER_VERSION') or '0.10.0'}"
GRPC_PORT = 7000
HTTP_PORT = 7001
SERVICE = "cat-orders"

pytestmark = pytest.mark.docker


@message_type("cat.PlaceOrder", version=1)
@dataclass
class PlaceOrderV1:
    order_id: str


@message_type("cat.Receipt", version=1)
@dataclass
class ReceiptV1:
    order_id: str


@message_type("cat.PlaceOrder", version=2)
@dataclass
class PlaceOrderV2:
    order_id: str
    quantity: int


@message_type("cat.Receipt", version=2)
@dataclass
class ReceiptV2:
    order_id: str
    total: int


@message_type("cat.PlaceOrder", version=1)
@dataclass
class PlaceOrderChanged:
    """The same type and version as :class:`PlaceOrderV1` with another shape: a changed schema without a new version."""

    order_id: str
    express: bool


@message_type("cat.Shipped", version=3)
@dataclass
class Shipped:
    order_id: str


@dataclass(slots=True)
class Hub:
    host: str
    grpc_port: int
    http_port: int

    @property
    def address(self) -> str:
        return f"{self.host}:{self.grpc_port}"


def _wait_for(host: str, port: int, within: float = 60.0) -> None:
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        with contextlib.suppress(OSError), socket.create_connection((host, port), timeout=1.0):
            return
        time.sleep(0.2)
    raise AssertionError(f"the hub did not open {host}:{port} within {within} s")


@pytest.fixture
def hub() -> Iterator[Hub]:
    """A fresh hub with its catalogue on (the default), stopped when the test ends."""
    from testcontainers.core.container import DockerContainer

    container = (
        DockerContainer(HUB_IMAGE).with_exposed_ports(GRPC_PORT, HTTP_PORT).with_env("SNODRA_SERVER_OTLP_ENDPOINT", "")
    )
    try:
        container.start()
    except Exception as error:
        if os.environ.get("CI"):
            raise
        pytest.skip(f"the catalogue end-to-end tests need Docker and {HUB_IMAGE}: {error}")
    try:
        running = Hub(
            container.get_container_host_ip(),
            int(container.get_exposed_port(GRPC_PORT)),
            int(container.get_exposed_port(HTTP_PORT)),
        )
        _wait_for(running.host, running.grpc_port)
        yield running
    finally:
        with contextlib.suppress(Exception):
            container.stop()


def _app(hub: Hub, service_name: str, instance_id: str, **settings: Any) -> App:
    """An app of the test's, shut down when the test ends; ``hubs`` is the real hub's address."""
    return new_app(
        [],
        service_name=service_name,
        instance_id=instance_id,
        hub_address=(hub.address,),
        reconnect_backoff=(0.2, 1.0),
        **settings,
    )


async def _serve_v1(hub: Hub, instance: str = "v1-1") -> tuple[App, list[dict[str, str]]]:
    app = _app(hub, SERVICE, instance)
    seen: list[dict[str, str]] = []

    @app.command_handler
    async def place(command: PlaceOrderV1) -> ReceiptV1:
        info = current_message()
        assert info is not None
        seen.append(dict(info.headers))
        return ReceiptV1(f"v1:{command.order_id}")

    await app.start()
    await app.ready(15.0)
    return app, seen


async def _serve_v2(hub: Hub, instance: str = "v2-1") -> tuple[App, list[dict[str, str]]]:
    app = _app(hub, SERVICE, instance)
    seen: list[dict[str, str]] = []

    @app.command_handler
    async def place(command: PlaceOrderV2) -> ReceiptV2:
        info = current_message()
        assert info is not None
        seen.append(dict(info.headers))
        return ReceiptV2(f"v2:{command.order_id}", command.quantity * 10)

    await app.start()
    await app.ready(15.0)
    return app, seen


async def _sender(hub: Hub) -> App:
    app = _app(hub, "cat-sender", "s-1")
    await app.start()
    await app.ready(15.0)
    return app


@contextlib.asynccontextmanager
async def _catalogue(hub: Hub) -> AsyncIterator[hub_pb2_grpc.CatalogStub]:
    async with grpc.aio.insecure_channel(hub.address) as channel:
        yield hub_pb2_grpc.CatalogStub(channel)  # type: ignore[no-untyped-call]


def _entries(listed: hub_pb2.ListCatalogResponse, type_: str) -> list[hub_pb2.CatalogEntry]:
    """The entries of ``type_`` by their versions: the test does not rest on the order the hub lists in."""
    return sorted((e for e in listed.entries if e.type == type_), key=lambda e: (e.payload_version, e.response_version))


def _http_catalogue(hub: Hub) -> dict[str, Any]:
    with urllib.request.urlopen(f"http://{hub.host}:{hub.http_port}/api/v1/catalog", timeout=10) as response:
        body: dict[str, Any] = json.loads(response.read())
    return body


async def test_two_services_of_one_type_at_1_1_and_2_2_route_exactly_and_catalog_list_shows_both(hub: Hub) -> None:
    _, v1 = await _serve_v1(hub)
    _, v2 = await _serve_v2(hub)
    sender = await _sender(hub)

    assert (await sender.commands.send(PlaceOrderV1("a"), ReceiptV1)).order_id == "v1:a"
    assert (await sender.commands.send(PlaceOrderV2("b", 4), ReceiptV2)).order_id == "v2:b"
    assert len(v1) == 1
    assert len(v2) == 1
    assert (v1[0]["snodra-schema-version"], v1[0]["snodra-response-schema-version"]) == ("1", "1")
    assert (v2[0]["snodra-schema-version"], v2[0]["snodra-response-schema-version"]) == ("2", "2")
    assert (await sender.commands.send(PlaceOrderV2("c", 4), ReceiptV2)).total == 40

    async with _catalogue(hub) as catalogue:
        listed = await catalogue.List(hub_pb2.ListCatalogRequest())
    entries = _entries(listed, "cat.PlaceOrder")
    assert [(e.payload_version, e.response_version) for e in entries] == [(1, 1), (2, 2)]
    for entry in entries:
        assert entry.kind == hub_pb2.CONTRACT_KIND_COMMAND
        assert list(entry.services) == [SERVICE]
    first, second = entries
    assert first.payload_schema.decode() == canonical(schema_of(PlaceOrderV1, "cat.PlaceOrder")), "the canonical schema"
    assert second.payload_schema.decode() == canonical(schema_of(PlaceOrderV2, "cat.PlaceOrder"))
    assert second.response_schema.decode() == canonical(schema_of(ReceiptV2, "cat.Receipt"))
    assert '"quantity"' in second.payload_schema.decode()
    assert '"quantity"' not in first.payload_schema.decode()


async def test_a_changed_schema_at_the_same_version_is_refused_with_the_hubs_failed_precondition_text(hub: Hub) -> None:
    await _serve_v1(hub)

    changed = _app(hub, SERVICE, "changed-1")

    @changed.command_handler
    async def place(command: PlaceOrderChanged) -> ReceiptV1:
        return ReceiptV1(command.order_id)

    await changed.start()
    await eventually(lambda: changed.rejection is not None, 15.0)
    rejection = changed.rejection
    assert rejection is not None
    assert rejection.code == "FAILED_PRECONDITION"
    assert (
        "cat.PlaceOrder (payload 1, response 1) already has a live definition with a different schema"
        in rejection.message
    )
    assert "a changed schema needs a new version" in rejection.message
    assert changed.hub_ids() == [], "the instance is not registered"

    # The live contract is untouched, and the refusal listed nothing of the changed one.
    async with _catalogue(hub) as catalogue:
        listed = await catalogue.List(hub_pb2.ListCatalogRequest())
    entries = _entries(listed, "cat.PlaceOrder")
    assert [(e.payload_version, e.response_version) for e in entries] == [(1, 1)]
    assert '"express"' not in entries[0].payload_schema.decode()


async def test_an_event_consumers_contract_is_declared_and_listed_on_the_hub(hub: Hub) -> None:
    app = _app(hub, "cat-shipping", "e-1", store=MemoryStore(), event_store=MemoryEventStore(), outbox_enabled=False)

    @app.event_handler
    async def shipped(event: Shipped) -> None: ...

    await app.start()
    await app.ready(15.0)

    # Events are not part of the Catalog service: the hub lists the consumer's service for the type on its HTTP API.
    body = await asyncio.to_thread(_http_catalogue, hub)
    events = [e for e in body["events"] if e["type"] == "cat.Shipped"]
    assert len(events) == 1, body
    event = events[0]
    assert event["version"] == 3
    assert event["services"] == ["cat-shipping"]
    assert canonical(json.dumps(event["schema"])) == canonical(schema_of(Shipped, "cat.Shipped"))


async def test_a_request_for_a_version_nobody_serves_is_no_handler_naming_the_live_versions(hub: Hub) -> None:
    await _serve_v2(hub)
    sender = await _sender(hub)

    with pytest.raises(HubError) as raised:
        await sender.commands.send(PlaceOrderV1("lonely"), ReceiptV1)
    assert raised.value.code == ErrorCode.NO_HANDLER
    hubs_text = "no handler for cat.PlaceOrder (payload 1, response 1); live: (payload 2, response 2)"
    assert raised.value.detail == hubs_text, "the hub's exact text, with the live versions, is exposed"
    assert raised.value.message == f"No handler registered for 'cat.PlaceOrder': {hubs_text}"
    assert (await sender.commands.send(PlaceOrderV2("ok", 1), ReceiptV2)).order_id == "v2:ok", (
        "the served version still answers"
    )
