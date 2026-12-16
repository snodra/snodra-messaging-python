"""The package README's Python blocks, kept where the README test finds them and mypy checks them."""

from typing import Any

# snippet:mongo-usage begin
import snodra
from snodra_mongo import MongoConfig, MongoStore


async def serve(events: snodra.EventStore) -> None:
    store = MongoStore(MongoConfig.from_env())
    try:
        settings = snodra.Settings.from_env(service_name="orders-service")
        # The event store reads what the relay publishes; the message store holds the outbox and markers.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await store.close()


# snippet:mongo-usage end


async def _write(store: MongoStore, entry: snodra.OutboxEntry, order: dict[str, Any]) -> None:
    # snippet:mongo-transaction begin
    async with store.transaction() as tx:
        await store.outbox.append(entry)
        session = store.session(tx)
        await store.database["orders"].insert_one(order, session=session)
    # snippet:mongo-transaction end
