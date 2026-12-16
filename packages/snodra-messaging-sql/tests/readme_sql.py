"""The package README's Python blocks, kept where the README test finds them and mypy checks them."""

from typing import Any

# snippet:sql-usage begin
import snodra
from snodra_sql import SqlConfig, SqlStore


async def serve(events: snodra.EventStore) -> None:
    store = SqlStore(SqlConfig.from_env())
    try:
        settings = snodra.Settings.from_env(service_name="orders-service")
        # The event store reads what the relay publishes; the message store holds the outbox and markers.
        app = snodra.App(settings, store=store, event_store=events)
        await app.run()
    finally:
        await store.close()


# snippet:sql-usage end


async def _write(store: SqlStore, pool: Any, entry: snodra.OutboxEntry, order: Any) -> None:
    # snippet:sql-transaction begin
    async with pool.acquire() as conn, conn.transaction(), store.transaction(conn=conn):
        await store.outbox.append(entry)
        await conn.execute("INSERT INTO orders (id) VALUES ($1)", order.id)
    # snippet:sql-transaction end
