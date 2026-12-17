"""The SQL add-on's behaviour on both engines: claims, rollbacks, the service's transaction, isolation, the
application's clock, the PostgreSQL wake-up and the background purge."""

from __future__ import annotations

import asyncio
import contextlib
import uuid
from collections.abc import Awaitable, Callable
from typing import Any, cast

import pytest
from snodra import (
    DeadLetter,
    DeadLetterError,
    DeadLetterReason,
    InvalidMessage,
    Locked,
    MessageStoreFailed,
    OutboxEntry,
    Parked,
    ProcessedMarker,
    ReplayRange,
    Tx,
    bind_transaction,
    unbind_transaction,
)
from snodra_sql import SqlConfig, SqlStore
from snodra_sql.sql import _ms_value, _MySQLTarget

pytestmark = pytest.mark.timeout(300)

MakeConfig = Callable[..., SqlConfig]


class _Rollback(Exception):
    """Ends a store transaction without committing it."""


def _entry(*, type_name: str = "conformance.Test", created_at_ms: int | None = None, seq: int = 0) -> OutboxEntry:
    return OutboxEntry(
        id=str(uuid.uuid4()),
        type_name=type_name,
        key=f"key-{seq}",
        headers={"correlationId": str(uuid.uuid4()), "userId": ""},
        payload=b'{"seq":1,"text":"\xc3\xa9"}',
        created_at_ms=created_at_ms if created_at_ms is not None else 1_800_000_000_000,
        seq=seq,
    )


def _marker() -> ProcessedMarker:
    return ProcessedMarker(
        id=f"processor:conformance:{uuid.uuid4()}",
        type_name="conformance.Happened",
        processed_at_ms=1_800_000_000_000,
    )


def _stage_marker(processor: str, source: str, segment: str, position: str) -> ProcessedMarker:
    return ProcessedMarker(
        id=f"processor:{processor}:{uuid.uuid4()}",
        type_name="conformance.Happened",
        processed_at_ms=1_800_000_000_000,
        processor=processor,
        source=source,
        segment=segment,
        position=position,
    )


async def _holds(value: bool) -> bool:
    return value


async def wait_for(what: str, condition: Callable[[], Awaitable[bool]], *, within: float = 10.0) -> None:
    """Waits until the asynchronous ``condition`` holds, failing with ``what`` after ``within`` seconds."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + within
    while not await condition():
        if loop.time() >= deadline:
            raise AssertionError(f"{what} within {within:g} s")
        await asyncio.sleep(0.02)


async def test_a_claim_skips_a_row_another_transaction_holds(store: SqlStore, server: Any, database: str) -> None:
    base = 1_800_000_000_000
    entries = [_entry(created_at_ms=base + offset, seq=offset) for offset in (0, 1000, 2000)]
    for entry in entries:
        await store.outbox.append_now(entry)
    holder = await server.connect(database)
    try:
        if store.name == "postgres":
            held = holder.transaction()
            await held.start()
            await holder.fetchval("SELECT id FROM snodra_outbox WHERE id = $1 FOR UPDATE", entries[1].id)
        else:
            await holder.query("START TRANSACTION")
            async with holder.cursor() as cursor:
                await cursor.execute("SELECT id FROM snodra_outbox WHERE id = %s FOR UPDATE", (entries[1].id,))
        claimed = await store.outbox.claim("relay-a", 60.0, 10)
        assert [entry.id for entry in claimed] == [entries[0].id, entries[2].id], "the held entry is skipped"
        if store.name == "postgres":
            await held.rollback()
        else:
            await holder.rollback()
        claimed = await store.outbox.claim("relay-b", 60.0, 10)
        assert [entry.id for entry in claimed] == [entries[1].id], "the released entry is claimed next"
        await store.outbox.mark_sent([entry.id for entry in entries])
    finally:
        await server.close(holder)


async def test_a_rolled_back_transaction_leaves_nothing(store: SqlStore) -> None:
    entry = _entry()
    marker = _marker()
    try:
        async with store.transaction():
            await store.outbox.append(entry)
            assert await store.processed.record(marker)
            raise _Rollback
    except _Rollback:
        pass
    assert await store.outbox.pending() == 0, "the rolled-back entry is gone"
    assert not await store.processed.exists(marker.id), "the rolled-back marker is gone"

    async with store.transaction():
        await store.outbox.append(entry)
        assert await store.processed.record(marker)
    assert await store.outbox.pending() == 1, "the committed entry is pending"
    assert await store.processed.exists(marker.id), "the committed marker is recorded"


async def test_the_services_connection_binds_the_stores_writes(store: SqlStore, server: Any, database: str) -> None:
    conn = await server.connect(database)
    entry = _entry()
    marker = _marker()
    try:
        if store.name == "postgres":
            service = conn.transaction()
            await service.start()
        else:
            await conn.query("START TRANSACTION")
        async with store.transaction(conn=conn):
            await store.outbox.append(entry)
            assert await store.processed.record(marker)
        assert await store.outbox.pending() == 0, "the store did not commit the service's transaction"
        if store.name == "postgres":
            await service.rollback()
        else:
            await conn.rollback()
        assert await store.outbox.pending() == 0, "the service's rollback removed the entry"
        assert not await store.processed.exists(marker.id), "the service's rollback removed the marker"

        if store.name == "postgres":
            service = conn.transaction()
            await service.start()
        else:
            await conn.query("START TRANSACTION")
        async with store.transaction(conn=conn):
            await store.outbox.append(entry)
            assert await store.processed.record(marker)
        if store.name == "postgres":
            await service.commit()
        else:
            await conn.commit()
        assert await store.outbox.pending() == 1, "the service's commit kept the entry"
        assert await store.processed.exists(marker.id), "the service's commit kept the marker"
        await store.outbox.mark_sent([entry.id])
    finally:
        await server.close(conn)


async def test_the_stores_own_transactions_are_read_committed(store: SqlStore) -> None:
    tx = await store.begin()
    inner = cast(Any, tx.inner)
    conn = inner.conn
    try:
        before = await store._fetchval(conn, "SELECT COUNT(*) AS n FROM snodra_outbox")
        await store.outbox.append_now(_entry())
        after = await store._fetchval(conn, "SELECT COUNT(*) AS n FROM snodra_outbox")
        assert (before, after) == (0, 1), "the own transaction did not see the row committed after it began"
    finally:
        await store.rollback(tx)


async def test_the_application_clock_stamps_the_stores_times(store: SqlStore) -> None:
    at = 1_800_000_000_000
    store.use_clock(lambda: at)
    sent, failed = _entry(seq=0), _entry(seq=1)
    await store.outbox.append_now(sent)
    await store.outbox.append_now(failed)
    claimed = await store.outbox.claim("relay-a", 30.0, 10)
    assert len(claimed) == 2
    async with store._read() as conn:
        row = await store._fetchone(
            conn,
            "SELECT sent_at, failed_at, lease_until FROM snodra_outbox WHERE id = ?",
            (sent.id,),
        )
    assert row is not None
    assert _ms_value(row["lease_until"]) == at + 30_000, "the claim's lease uses the application's clock"
    await store.outbox.mark_sent([sent.id])
    await store.outbox.mark_failed(failed.id, "conformance: given up")
    async with store._read() as conn:
        sent_row = await store._fetchone(conn, "SELECT sent_at FROM snodra_outbox WHERE id = ?", (sent.id,))
        failed_row = await store._fetchone(conn, "SELECT failed_at FROM snodra_outbox WHERE id = ?", (failed.id,))
    assert sent_row is not None
    assert _ms_value(sent_row["sent_at"]) == at
    assert failed_row is not None
    assert _ms_value(failed_row["failed_at"]) == at


async def test_a_commit_wakes_the_relay_and_a_rollback_does_not(store: SqlStore) -> None:
    if store.name != "postgres":
        pytest.skip("MySQL has no append notification: the relay polls")
    wakes: list[None] = []
    listener = store.outbox.on_append(lambda: wakes.append(None))
    try:
        await wait_for("the listener to establish LISTEN", lambda: _holds(store.listens >= 1), within=10)
        await asyncio.sleep(0.3)
        wakes.clear()
        try:
            async with store.transaction():
                await store.outbox.append(_entry())
                raise _Rollback
        except _Rollback:
            pass
        await asyncio.sleep(0.5)
        assert not wakes, "a rollback woke the relay"
        async with store.transaction():
            await store.outbox.append(_entry())
        await wait_for("a commit to wake the relay", lambda: _holds(bool(wakes)), within=5)
        assert len(wakes) == 1, "the commit woke the relay exactly once, not the rollback"
    finally:
        listener.close()


async def test_mysql_has_no_listener_and_appends_poll(store: SqlStore) -> None:
    if store.name != "mysql":
        pytest.skip("PostgreSQL listens; the wake-up is tested there")
    wakes: list[None] = []
    listener = store.outbox.on_append(lambda: wakes.append(None))
    try:
        await store.outbox.append_now(_entry())
        await asyncio.sleep(0.2)
        assert store.listens == 0
        assert not wakes
    finally:
        listener.close()


@pytest.mark.timeout(300)
async def test_the_background_purge_removes_what_the_retention_lets_go(
    server: Any, database: str, make_config: MakeConfig
) -> None:
    store = SqlStore(make_config(purge_interval=0.05, outbox_retention=0.001))
    try:
        await store.open()
        await store.init_schema()
        entry = _entry()
        await store.outbox.append_now(entry)
        assert len(await store.outbox.claim("relay", 60.0, 1)) == 1
        await store.outbox.mark_sent([entry.id])
        task = asyncio.create_task(store.background(), name="snodra:sql:test-background")
        try:

            async def gone() -> bool:
                async with store._read() as conn:
                    value = await store._fetchval(conn, "SELECT COUNT(*) AS n FROM snodra_outbox")
                return int(value or 0) == 0

            await wait_for("the background purge to remove the sent entry", gone, within=10)
        finally:
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
    finally:
        await store.close()


async def test_the_purge_keeps_a_row_updated_while_it_waits(store: SqlStore, server: Any, database: str) -> None:
    """Two sessions: A updates the expired row (sent again) and holds it uncommitted while B's purge, which has
    chosen it, waits on A's row lock. Once A commits the row no longer matches the purge's condition: the purge
    deletes nothing and the row stays. On PostgreSQL the DELETE repeats the condition outside the LIMIT subquery."""
    entry = _entry()
    await store.outbox.append_now(entry)
    await store.outbox.mark_sent([entry.id])
    bound = store._now() + 10_000
    holder = await server.connect(database)
    purge: asyncio.Task[int] | None = None
    committed = False
    try:
        if store.name == "postgres":
            tx = holder.transaction()
            await tx.start()
            await holder.execute(
                "UPDATE snodra_outbox SET sent_at = $1 WHERE id = $2",
                store._time(bound + 60_000),
                entry.id,
            )
        else:
            await holder.query("START TRANSACTION")
            async with holder.cursor() as cursor:
                await cursor.execute(
                    "UPDATE snodra_outbox SET sent_at = %s WHERE id = %s",
                    (store._time(bound + 60_000), entry.id),
                )
                assert cursor.rowcount == 1
        purge = asyncio.create_task(store._purge_table("snodra_outbox", "id", "sent_at < ?", bound))
        waiting = (
            "SELECT COUNT(*) AS n FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'"
            if store.name == "postgres"
            else "SELECT COUNT(*) AS n FROM performance_schema.data_lock_waits"
        )
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 20.0
        while True:
            async with store._read() as conn:
                count = await store._fetchval(conn, waiting)
            if int(count or 0) > 0:
                break
            if purge.done():
                raise AssertionError(f"the purge ended without waiting on the row lock: {purge.result()}")
            if loop.time() >= deadline:
                raise AssertionError("the purge never waited on the row lock")
            await asyncio.sleep(0.02)
        if store.name == "postgres":
            await tx.commit()
        else:
            await holder.commit()
        committed = True
        assert await asyncio.wait_for(purge, 30.0) == 0, "the row was updated while the purge waited: kept"
    finally:
        if not committed:
            if store.name == "postgres":
                with contextlib.suppress(Exception):
                    await tx.rollback()
            else:
                with contextlib.suppress(Exception):
                    await holder.rollback()
        if purge is not None and not purge.done():
            purge.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await purge
        await server.close(holder)
    async with store._read() as conn:
        left = await store._fetchval(conn, "SELECT COUNT(*) AS n FROM snodra_outbox WHERE id = ?", (entry.id,))
    assert int(left or 0) == 1, "the row another session brought back inside the retention was deleted"


async def test_a_foreign_transaction_is_refused(store: SqlStore) -> None:
    with pytest.raises(MessageStoreFailed, match="another message store's transaction"):
        await store.outbox.append(_entry(), tx=Tx(object()))


async def test_a_foreign_bound_transaction_is_refused_by_the_context(store: SqlStore) -> None:
    token = bind_transaction(Tx(object()))
    try:
        with pytest.raises(MessageStoreFailed, match="another message store's transaction"):
            async with store.transaction():
                pass
    finally:
        unbind_transaction(token)


def test_on_append_outside_a_running_loop_is_a_no_op() -> None:
    """A relay may register outside a loop; without one the store has no listener and the relay polls."""
    store = SqlStore(SqlConfig(url="postgres://u@h/db"))
    listener = store.outbox.on_append(lambda: None)
    listener.close()


def test_the_mysql_password_is_not_in_the_array_repr() -> None:
    target = _MySQLTarget.parse("mysql://user:secret@localhost:3306/db")
    assert "secret" not in repr(target)
    assert target.password == "secret"


@pytest.mark.parametrize(
    "url",
    [
        "mysql://user:se/cret@localhost/db",
        "mysql://user:S3cr3t@localhost:S3cr3t/db",
        "mysql://user:S3cr3t@localhost:99999/db",
        "mysql://user:S3cr3t@localhost:-1/db",
        "mysql://user:S3cr3t@[localhost/db",
    ],
)
def test_a_mysql_url_that_cannot_be_read_never_shows_the_password(url: str) -> None:
    with pytest.raises(ValueError, match="the MySQL URL cannot be read") as refused:
        _MySQLTarget.parse(url)
    for text in (str(refused.value), repr(refused.value)):
        assert "S3cr3t" not in text
        assert "cret" not in text
    assert refused.value.__cause__ is None
    assert refused.value.__suppress_context__


def test_a_mysql_password_option_is_not_in_the_repr() -> None:
    target = _MySQLTarget.parse("mysql://user@localhost/db?password=S3cr3t&connect_timeout=5")
    assert "S3cr3t" not in repr(target)
    assert target.kwargs()["password"] == "S3cr3t"
    assert target.kwargs()["connect_timeout"] == 5
    assert "connect_timeout" in repr(target)
    query_wins = _MySQLTarget.parse("mysql://user:inline@localhost/db?password=S3cr3t")
    assert "S3cr3t" not in repr(query_wins)
    assert "inline" not in repr(query_wins)
    assert query_wins.kwargs()["password"] == "S3cr3t"


async def test_an_empty_claim_owner_is_refused(store: SqlStore) -> None:
    """An empty owner cannot be told apart from nobody in the owner column."""
    with pytest.raises(InvalidMessage, match="non-empty claim owner"):
        await store.outbox.claim("", 60.0, 1)


async def test_a_lone_surrogate_in_an_entry_is_refused(store: SqlStore) -> None:
    """A Python string can hold a lone surrogate, which is not UTF-8 and no database can keep."""
    entry = _entry()
    entry = OutboxEntry(
        id=entry.id,
        type_name=entry.type_name,
        key=entry.key,
        headers={"x": "\ud800"},
        payload=entry.payload,
        created_at_ms=entry.created_at_ms,
        seq=entry.seq,
    )
    with pytest.raises(InvalidMessage, match="not UTF-8"):
        await store.outbox.append_now(entry)
    assert await store.outbox.pending() == 0


async def test_delete_markers_removes_only_the_range(store: SqlStore) -> None:
    """A reset deletes exactly its processor's stage-1 markers in its ranges: numeric positions by value, text
    positions by bytes, never a marker without a position or another processor/source/segment."""
    nine = _stage_marker("default", "s", "0", "9")
    ten = _stage_marker("default", "s", "0", "10")
    text = _stage_marker("default", "s", "0", "x7")
    none = _stage_marker("default", "s", "0", "")
    other_processor = _stage_marker("mail", "s", "0", "10")
    other_source = _stage_marker("default", "other", "0", "10")
    other_segment = _stage_marker("default", "s", "1", "10")
    for marker in (nine, ten, text, none, other_processor, other_source, other_segment):
        assert await store.processed.record(marker), marker.id
    deleted = await store.processed.delete_markers(
        "default",
        [
            ReplayRange(source="s", segment="0", start="10", until="20"),
            ReplayRange(source="s", segment="0", start="x0", until="y"),
        ],
    )
    assert deleted == 2, "ten and x7"
    for marker, exists in {
        nine: True,
        ten: False,
        text: False,
        none: True,
        other_processor: True,
        other_source: True,
        other_segment: True,
    }.items():
        assert await store.processed.exists(marker.id) == exists, marker.id


async def test_a_dead_letter_payload_is_text_or_binary_and_expiry_is_its_retention(store: SqlStore) -> None:
    """The layout's text/binary payload split keeps every byte; a letter whose expire_at passed is invisible and its
    id is free again, so a park replaces it."""
    t0 = 1_800_000_000_000

    def letter(letter_id: str, payload: bytes, expire_at_ms: int) -> DeadLetter:
        return DeadLetter(
            id=letter_id,
            processor="orders",
            source="snodra.events",
            segment="0",
            position="1",
            key=None,
            event_id="evt-1",
            event_type="orders.OrderShipped",
            headers={"type": "orders.OrderShipped"},
            payload=payload,
            reason=DeadLetterReason.HANDLER_FAILED,
            error=DeadLetterError.new("RuntimeError", "boom"),
            blocked_by=None,
            attempts=1,
            parked_at_ms=t0,
            last_attempt_at_ms=t0,
            expire_at_ms=expire_at_ms,
            replay=False,
        )

    text = letter("conformance:snodra.events:0:text", b'{"text":"\xc3\xa9"}', t0 + 86_400_000)
    binary = letter("conformance:snodra.events:0:binary", b"\xff\xfe\x00\x01", t0 + 86_400_000)
    for row in (text, binary):
        assert await store.dead_letters.park(row) is Parked.NEW
    async with store._read() as conn:
        text_row = await store._fetchone(
            conn, "SELECT payload, payload_binary FROM snodra_dead_letters WHERE id = ?", (text.id,)
        )
        binary_row = await store._fetchone(
            conn, "SELECT payload, payload_binary FROM snodra_dead_letters WHERE id = ?", (binary.id,)
        )
    assert text_row is not None
    assert text_row["payload"] == '{"text":"é"}'
    assert text_row["payload_binary"] is None
    assert binary_row is not None
    assert binary_row["payload"] is None
    assert binary_row["payload_binary"] == b"\xff\xfe\x00\x01"
    found_text = await store.dead_letters.get(text.id)
    assert found_text is not None
    assert found_text.payload == text.payload
    found_binary = await store.dead_letters.get(binary.id)
    assert found_binary is not None
    assert found_binary.payload == binary.payload

    expired = letter("conformance:snodra.events:0:expired", b"{}", 1)
    assert await store.dead_letters.park(expired) is Parked.NEW
    assert await store.dead_letters.get(expired.id) is None, "expired: invisible"
    assert await store.dead_letters.count("orders") == 2, "expired letters are not counted or blocking"
    replacement = letter(expired.id, b'{"fresh":true}', t0 + 86_400_000)
    assert await store.dead_letters.park(replacement) is Parked.NEW, "the id is free again"
    found = await store.dead_letters.get(expired.id)
    assert found is not None
    assert found.payload == b'{"fresh":true}'


async def test_a_renewal_that_writes_the_same_values_is_still_taken(store: SqlStore) -> None:
    """A retried request can renew with the same lease and time; MySQL must report the matched row, not the changed
    one, so the holder is not refused its own lock."""
    processor = f"conformance-{uuid.uuid4()}"
    assert await store.control.lock(processor, "op-1", 1_800_000_005_000, 1_800_000_000_000) == Locked.was_taken()
    assert await store.control.lock(processor, "op-1", 1_800_000_005_000, 1_800_000_000_000) == Locked.was_taken()
    assert await store.control.extend(processor, "op-1", 1_800_000_005_000, 1_800_000_000_000)
    assert await store.control.release(processor, "op-1", 1_800_000_000_000)


async def test_two_instances_preparing_one_operation_both_hold_the_lock(store: SqlStore) -> None:
    """The hub prepares every instance with the same operation; a prepare that loses the race to the other
    instance's commit must be recognised as a renewal of the same operation, not as another holder.

    On MySQL the store's no-op ON DUPLICATE KEY UPDATE locks the control row in ``_ensure``, so two ``lock``
    calls serialise before the renew; this stress run is defensive there. PostgreSQL's INSERT ... ON CONFLICT DO
    NOTHING leaves the row free, so the deterministic test below forces the interleaving.
    """
    now = 1_800_000_000_000
    for _ in range(30):
        processor = f"conformance-{uuid.uuid4()}"
        outcomes = await asyncio.gather(
            store.control.lock(processor, "op-1", now + 30_000, now),
            store.control.lock(processor, "op-1", now + 30_000, now),
        )
        assert all(outcome == Locked.was_taken() for outcome in outcomes), outcomes
        assert await store.control.release(processor, "op-1", now)


async def test_a_concurrent_preparation_on_postgres_is_a_renewal(store: SqlStore) -> None:
    """Force the PostgreSQL interleaving: the second instance's renew misses the first instance's uncommitted
    take, its take queues behind the row lock and matches nothing after the commit, and the store must see that
    the holder is its own operation and renew it. The same test fails when the recovery renewal is removed."""
    if store.name != "postgres":
        pytest.skip(
            "MySQL's ensureControl locks the control row before the renew; the race is not reachable through lock"
        )
    other = SqlStore(store.config)
    try:
        await other.open()
        now = 1_800_000_000_000
        processor = f"conformance-{uuid.uuid4()}"
        await store.control.set_paused(processor, False, "test", now)

        a_renewed, b_renewed, a_took = asyncio.Event(), asyncio.Event(), asyncio.Event()
        allow_a_take, allow_b_take, allow_a_commit = asyncio.Event(), asyncio.Event(), asyncio.Event()

        async def first_step(step: str) -> None:
            if step == "renewed":
                a_renewed.set()
                await allow_a_take.wait()
            elif step == "taken":
                a_took.set()
                await allow_a_commit.wait()

        async def second_step(step: str) -> None:
            if step == "renewed":
                b_renewed.set()
                await allow_b_take.wait()

        store._lock_step = first_step
        other._lock_step = second_step
        first = asyncio.create_task(store.control.lock(processor, "op-1", now + 30_000, now))
        await asyncio.wait_for(a_renewed.wait(), 10)
        second = asyncio.create_task(other.control.lock(processor, "op-1", now + 30_000, now))
        await asyncio.wait_for(b_renewed.wait(), 10)
        allow_a_take.set()
        await asyncio.wait_for(a_took.wait(), 10)
        allow_b_take.set()
        await asyncio.sleep(0.2)  # let B's take queue behind A's row lock
        allow_a_commit.set()
        outcomes = await asyncio.wait_for(asyncio.gather(first, second), 10)
        assert all(outcome == Locked.was_taken() for outcome in outcomes), outcomes
    finally:
        await other.close()


async def test_notify_false_on_postgres_registers_no_listener(store: SqlStore) -> None:
    if store.name != "postgres":
        pytest.skip("MySQL has no notification at all")
    from dataclasses import replace

    quiet = SqlStore(replace(store.config, notify=False))
    wakes: list[None] = []
    listener = quiet.outbox.on_append(lambda: wakes.append(None))
    try:
        await quiet.outbox.append_now(_entry())
        await asyncio.sleep(0.2)
        assert quiet.listens == 0
        assert not wakes
    finally:
        listener.close()
        await quiet.close()


async def test_a_negative_purge_interval_waits_for_cancellation(store: SqlStore) -> None:
    assert store.config.purge_interval == -1.0
    task = asyncio.create_task(store.background(), name="snodra:sql:test-negative-background")
    await asyncio.sleep(0.1)
    assert not task.done(), "a negative interval returns instead of waiting"
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
