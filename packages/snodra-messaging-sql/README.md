<p align="center">
  <img alt="Snodra Messaging for Python mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-sql</h1>

<p align="center">
  The PostgreSQL and MySQL message store for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pypi.org/project/snodra-messaging-sql/"><img alt="PyPI" src="https://img.shields.io/pypi/v/snodra-messaging-sql"></a>
  <a href="https://snodra.damoreira.com/docs/add-ons/sql-message-store/"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

The PostgreSQL and MySQL message store for the Snodra messaging suite: the outbox, the processed-event markers and the
rest of the message-store ports in the service's own database, on the shared SQL layout version 1 that every Snodra
library reads and writes.

## Install

```sh
pip install 'snodra-messaging-sql~=0.22.0'
```

It needs Python 3.12 or later and depends on `snodra-messaging` of the same version, `asyncpg` (PostgreSQL) and
`asyncmy` (MySQL). The core library never imports a SQL client; this add-on is where they live.

## Usage

```python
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
```

### Settings

`SqlConfig.from_env()` reads `SNODRA_STORE_SQL_URL` (required), `SNODRA_STORE_SQL_DIALECT` (`postgresql` or `mysql`),
`SNODRA_STORE_SQL_NOTIFY` (default true), `SNODRA_STORE_SQL_PURGE_INTERVAL_MS` (1 min; `0` turns the purge off) and the
core's retentions (`SNODRA_OUTBOX_RETENTION_MS`, `SNODRA_IDEMPOTENCY_RETENTION_MS`, ...), each duration also in its
unit form (`SNODRA_OUTBOX_RETENTION=7d`). The URL names the database: `postgres://` or `postgresql://` for PostgreSQL,
`mysql://` for MySQL; the dialect is read from the scheme when the variable is unset. The old `SNODRA_STORE_SQL_DRIVER`
is refused, naming `SNODRA_STORE_SQL_DIALECT`. In code the fields are `dialect`, `notify`, `purge_interval` and the
retentions `outbox_retention`, `idempotency_retention`, `external_calls_retention`, `sagas_ended_retention`,
`sagas_dispatch_retention`, `sagas_failed_retention` and `deadlines_retention`, in seconds.

The store implements every message-store port: the outbox, the processed-event markers, the dead letters, the
processor control state, the external-call records and the saga records. The level-3 and level-4 store checks pass on
both engines.

### The transaction is the service's

`async with store.transaction():` begins a transaction, binds it to the current context and commits on a clean exit or
rolls back on an exception. An outbox append and a processed marker recorded inside it join it. A service that already
runs a transaction on its own connection binds it with `store.transaction(conn=conn)`: the store writes on that
connection and never commits or rolls back the service's transaction.

```python
async with pool.acquire() as conn, conn.transaction(), store.transaction(conn=conn):
    await store.outbox.append(entry)
    await conn.execute("INSERT INTO orders (id) VALUES ($1)", order.id)
```

The store's own transactions (claims, the purge) run at READ COMMITTED. An outbox claim takes
`SELECT ... FOR UPDATE SKIP LOCKED` in `(created_at, seq)` order, so two relays on one outbox never hold the same entry.

### The layout

The schema files are the published version 1 files, byte for byte, embedded in the package
(`src/snodra_sql/schema/{postgresql,mysql}/V1__snodra.sql`) and checked against their published SHA-256 values.
`init_schema()` applies version 1 unless the database has it or later, under the database lock every Snodra library
uses, so instances starting together apply it once. `check_schema()` only checks it, for a service that runs its own
migrations. The add-on also reads `snodra_schema` and refuses a database below version 1. Schema versions are
additive: code that knows version 1 reads a database at version 1 or later.

PostgreSQL 13 or later; MySQL 8.0.17 or later on InnoDB with a strict `sql_mode` (MariaDB is not supported). The store
needs a connection pool of at least two connections: a write that commits on its own inside the service's transaction
takes a second one.

### Lifecycle

`App.start()` drives the store's lifecycle when it is the app's store: it hands the store the application's clock,
calls `init_schema()` (or `check_schema()` when `Settings.store_init_schema` is false) and starts `background()` in a
`snodra:store-background` task until shutdown. A failing schema step fails `start()`, naming the store; an error from
`background()` is logged and the app keeps running.

- `use_clock(clock)` sets the application's clock (epoch milliseconds), which stamps every time the store sets itself:
  an entry's sending, a claim's lease, a purge bound.
- `init_schema()` prepares the schema; `check_schema()` fails unless it is there. They are public for a store
  constructed after `app.start()`, or used outside an `App`.
- `background()` runs the retention purge every `purge_interval` seconds until it is cancelled. A negative interval
  turns it off and it waits for cancellation.
- `open()` opens the pool on demand; `close()` closes the pool and the PostgreSQL listener.

On PostgreSQL an append's transaction sends `pg_notify('snodra_outbox', '')` and `outbox.on_append(wake)` listens on a
connection of its own, so a relay claims as soon as an append commits; a rollback notifies nobody. MySQL has no such
notification and the relay polls.

## Documentation

The add-on's settings and guarantees: <https://snodra.damoreira.com/docs/add-ons/sql-message-store/>; the
message-store contract: <https://snodra.damoreira.com/docs/library-authors/message-store-add-ons/>; the library's
pages: <https://snodra.damoreira.com/docs/messaging/python/>. Where the public specification leaves a choice,
[SPEC-GAPS.md](https://github.com/snodra/snodra-messaging-python/blob/main/SPEC-GAPS.md) records what this library
does. The driver behaviour the add-on relies on is recorded in
[DRIVER-SPIKE.md](https://github.com/snodra/snodra-messaging-python/blob/main/packages/snodra-messaging-sql/DRIVER-SPIKE.md).

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

The tests start PostgreSQL and MySQL through Testcontainers (pinned by digest) and run the message-store conformance
kit against both. Docker is required:

```sh
uv run pytest -q packages/snodra-messaging-sql/tests
```

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
