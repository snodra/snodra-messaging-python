"""The probe declares the shared schema files, byte for byte, as the overrides of its commands: a Go and a Python probe
serve one type under one service name on a hub with its schema catalogue on."""

from __future__ import annotations

from collections.abc import AsyncIterator
from pathlib import Path

import pytest
from fakehub import FakeHub
from helpers import assert_no_library_tasks
from store_interop.service import Probe
from store_interop.settings import FAMILIES, KAFKA, Settings, database_name

SCHEMAS = Path(__file__).resolve().parents[1] / "schemas"


@pytest.fixture
async def hub() -> AsyncIterator[FakeHub]:
    h = await FakeHub.start()
    try:
        yield h
    finally:
        await h.stop()


def _settings(hub: FakeHub) -> Settings:
    return Settings.from_env(
        {
            "INTEROP_RUN": "run42",
            "INTEROP_LANGUAGE": "python",
            "INTEROP_HUB": hub.address,
            "INTEROP_FAMILIES": KAFKA,
            "INTEROP_KAFKA_BOOTSTRAP": "kafka:9092",
            "INTEROP_RABBITMQ_HOST": "rabbitmq",
            "INTEROP_POSTGRES_URL": f"postgresql://snodra:snodra@postgres:5432/{database_name('run42')}",
            "INTEROP_MYSQL_URL": f"mysql://snodra:snodra@mysql:3306/{database_name('run42')}",
            "INTEROP_MONGO_URI": "mongodb://mongo:27017/?replicaSet=rs0",
            "INTEROP_MONGO_DATABASE": database_name("run42"),
        }
    )


async def test_the_register_declares_every_shared_schema_as_an_override(hub: FakeHub) -> None:
    files = {f.name.removesuffix(".schema.json"): f.read_bytes() for f in SCHEMAS.glob("*.schema.json")}
    probe = Probe(_settings(hub), FAMILIES[KAFKA])
    try:
        # The app is started without the family's add-ons: the Register is what the test reads.
        await probe.app.start()
        r = await (await hub.next_stream()).recv_register()
        assert r.contracts, "the Register carries no contract"
        used: set[str] = set()
        for c in r.contracts:
            payload, response = f"{c.type}.v{c.payload_version}", f"{c.type}.Response.v1"
            assert c.schema_override, c.type
            assert (c.payload_version, c.response_version) == (1, 1), c.type
            assert c.payload_schema == files[payload], payload
            assert c.response_schema == files[response], response
            used |= {payload, response}
        assert set(files) == used, f"vendored but declared by no contract: {sorted(set(files) - used)}"
    finally:
        await probe.app.shutdown(timeout=2.0)
        await probe.close()
        assert_no_library_tasks()
