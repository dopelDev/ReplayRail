"""PostgreSQL-store details. The behaviors that every store shares are tested in
tests/test_store_contract.py. These tests need POSTGRES_URL, except the ones that only
build a store."""

from __future__ import annotations

import asyncio
import itertools
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import uuid4

import pytest

from replayrail import ReplayRail, ReplayRailConfig
from replayrail.errors import (
    CursorOutsideHistoryError,
    InvalidCursorError,
    ReplayWindowExpiredError,
    StoreError,
)
from replayrail.events import NewEvent, parse_stream_id, stream_id_gt
from replayrail.integrations.fastapi import ReplayRailWebSocket
from replayrail.stores.postgres import PostgresEventStore

TABLES = ("events", "channels", "event_ids")


@pytest.fixture
async def pool() -> AsyncIterator[Any]:
    if not os.getenv("POSTGRES_URL"):
        pytest.skip("POSTGRES_URL not set")
    asyncpg = pytest.importorskip("asyncpg")
    pool = await asyncpg.create_pool(os.environ["POSTGRES_URL"], min_size=1, max_size=10)
    try:
        yield pool
    finally:
        await pool.close()


@pytest.fixture
async def make_store(pool: Any) -> AsyncIterator[Callable[..., Awaitable[PostgresEventStore]]]:
    stores: list[PostgresEventStore] = []

    async def factory(**options: Any) -> PostgresEventStore:
        store = PostgresEventStore(pool, table_prefix=f"pg_{uuid4().hex[:12]}", **options)
        await store.create_tables()
        stores.append(store)
        return store

    yield factory
    for store in stores:
        await store.close()
        tables = ", ".join(f"{store.table_prefix}_{name}" for name in TABLES)
        await pool.execute("DROP TABLE IF EXISTS " + tables)


def order_created(**fields: Any) -> NewEvent:
    payload = fields.pop("payload", {})
    return NewEvent(channel="orders", type="order.created", payload=payload, **fields)


@pytest.mark.parametrize(
    "prefix",
    ["", "Replayrail", "1st", "replay-rail", "x; DROP TABLE y", "a" * 41],
)
def test_an_invalid_table_prefix_is_rejected(prefix: str) -> None:
    with pytest.raises(ValueError):
        PostgresEventStore(object(), table_prefix=prefix)


def test_schema_sql_names_the_three_tables() -> None:
    sql = PostgresEventStore(object(), table_prefix="app_events").schema_sql()

    for name in TABLES:
        assert f"CREATE TABLE IF NOT EXISTS app_events_{name} (" in sql


@pytest.mark.asyncio
async def test_create_tables_can_run_again(make_store: Any) -> None:
    store = await make_store()

    await store.create_tables()


@pytest.mark.asyncio
async def test_concurrent_publishes_to_one_channel_keep_commit_order(make_store: Any) -> None:
    store = await make_store()
    published: list[str] = []
    received: list[str] = []

    async def publish_25() -> None:
        for _ in range(25):
            published.append((await store.publish(order_created())).id)

    async def read_100() -> None:
        cursor = "0-0"
        while len(received) < 100:
            events = await store.read("orders", after=cursor, block_ms=200, limit=100)
            received.extend(event.id for event in events)
            cursor = received[-1] if received else cursor

    reading = asyncio.create_task(read_100())
    await asyncio.gather(*(publish_25() for _ in range(4)))
    # A reader that skipped an event would wait for it forever.
    await asyncio.wait_for(reading, timeout=10)

    assert sorted(received) == sorted(published)
    assert all(stream_id_gt(later, earlier) for earlier, later in itertools.pairwise(received))


@pytest.mark.asyncio
async def test_a_failed_publish_leaves_no_gap(make_store: Any) -> None:
    store = await make_store()
    first = await store.publish(order_created())

    # PostgreSQL rejects the NUL character in JSONB, after the ID has been taken.
    with pytest.raises(StoreError):
        await store.publish(order_created(payload={"text": "\u0000"}))

    assert await store.latest_cursor("orders") == first.id
    second = await store.publish(order_created())
    events = await store.replay("orders", after=None, limit=10)
    assert [event.id for event in events] == [first.id, second.id]


@pytest.mark.asyncio
async def test_approximate_trimming_waits_for_a_tenth_of_maxlen(make_store: Any) -> None:
    store = await make_store()
    for _ in range(21):
        await store.publish(order_created(), maxlen=20, approximate=True)

    # One event over maxlen is less than a tenth of it, so nothing is deleted yet.
    assert len(await store.replay("orders", after=None, limit=50)) == 21

    newest = await store.publish(order_created(), maxlen=20, approximate=True)
    events = await store.replay("orders", after=None, limit=50)
    assert len(events) == 20
    assert events[-1].id == newest.id


@pytest.mark.asyncio
async def test_concurrent_publishes_of_one_event_id_store_it_once(make_store: Any) -> None:
    store = await make_store(idempotency=True)
    event = order_created(event_id="evt_123")

    results = await asyncio.gather(*(store.publish(event) for _ in range(10)))

    assert len({result.id for result in results}) == 1
    assert len(await store.replay("orders", after=None, limit=20)) == 1


@pytest.mark.asyncio
async def test_a_waiting_read_survives_a_dropped_listening_connection(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store()
    reader = asyncio.create_task(store.read("orders", after="0-0", block_ms=0, limit=10))
    await asyncio.sleep(0.2)
    listener_pid = store._listener.get_server_pid()

    await pool.execute("SELECT pg_terminate_backend($1)", listener_pid)
    await asyncio.sleep(0.3)
    assert not reader.done()
    published = await store.publish(order_created())
    events = await asyncio.wait_for(reader, timeout=5)

    assert [event.id for event in events] == [published.id]
    assert store._listener.get_server_pid() != listener_pid


@pytest.mark.asyncio
async def test_close_leaves_the_pool_open(make_store: Any, pool: Any) -> None:
    store = await make_store()
    await store.read("orders", after="0-0", block_ms=10, limit=10)

    await store.close()

    assert await pool.fetchval("SELECT 1") == 1
    with pytest.raises(StoreError):
        await store.publish(order_created())


class FakeWebSocket:
    def __init__(self, **query_params: str) -> None:
        self.query_params = query_params
        self.sent: list[dict[str, Any]] = []
        self.closed: list[tuple[int, str | None]] = []
        self.incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def accept(self) -> None:
        pass

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed.append((code, reason))

    async def receive(self) -> dict[str, Any]:
        return await self.incoming.get()


async def wait_for_messages(websocket: FakeWebSocket, count: int) -> None:
    for _ in range(300):
        if len(websocket.sent) >= count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"expected {count} messages, got {len(websocket.sent)}")


@pytest.mark.asyncio
async def test_a_websocket_session_replays_and_follows_the_channel(make_store: Any) -> None:
    store = await make_store()
    rail = ReplayRail(store, config=ReplayRailConfig(websocket_read_block_ms=200))
    missed = await rail.publish(channel="orders", event_type="order.created", payload={"n": 1})
    websocket = FakeWebSocket(last_event_id="0-0")

    subscription = asyncio.create_task(
        ReplayRailWebSocket(rail).subscribe(websocket, channel="orders")
    )
    await wait_for_messages(websocket, 1)
    live = await rail.publish(channel="orders", event_type="order.created", payload={"n": 2})
    await wait_for_messages(websocket, 2)
    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.wait_for(subscription, timeout=2)

    assert [message["id"] for message in websocket.sent] == [missed.id, live.id]
    assert websocket.closed == []


class PausingPool:
    """Delegates to an asyncpg pool. Once, right after ``query`` returns, its connection
    waits for ``resume``, so that a test can act between two statements of the store."""

    def __init__(self, pool: Any, query: str) -> None:
        self._pool = pool
        self._query = query
        self.paused = asyncio.Event()
        self.resume = asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        return getattr(self._pool, name)

    def acquire(self) -> Any:
        return _PausingAcquire(self, self._pool.acquire())

    async def after_query(self, query: str) -> None:
        if query == self._query and not self.paused.is_set():
            self.paused.set()
            await self.resume.wait()


class _PausingAcquire:
    def __init__(self, owner: PausingPool, context: Any) -> None:
        self._owner = owner
        self._context = context

    async def __aenter__(self) -> Any:
        return _PausingConnection(self._owner, await self._context.__aenter__())

    async def __aexit__(self, *exc_info: object) -> Any:
        return await self._context.__aexit__(*exc_info)


class _PausingConnection:
    def __init__(self, owner: PausingPool, connection: Any) -> None:
        self._owner = owner
        self._connection = connection

    def __getattr__(self, name: str) -> Any:
        return getattr(self._connection, name)

    async def fetchrow(self, query: str, *args: Any) -> Any:
        row = await self._connection.fetchrow(query, *args)
        await self._owner.after_query(query)
        return row


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["replay", "read"])
async def test_a_trim_between_the_retention_check_and_the_read_drops_nothing(
    make_store: Any,
    pool: Any,
    operation: str,
) -> None:
    store = await make_store()
    events = [await store.publish(order_created(), maxlen=5, approximate=False) for _ in range(5)]
    cursor = events[1].id
    # A second store on the same tables, whose connection pauses once right after the
    # retention check, before the batch read (RR-CUR-01).
    paused = PausingPool(pool, store._oldest)
    reader = PostgresEventStore(paused, table_prefix=store.table_prefix)
    if operation == "replay":
        reading = asyncio.create_task(reader.replay("orders", after=cursor, limit=10))
    else:
        reading = asyncio.create_task(reader.read("orders", after=cursor, block_ms=None, limit=10))
    await asyncio.wait_for(paused.paused.wait(), timeout=5)

    # With maxlen=3, two more events delete every event up to and including events[3].
    for _ in range(2):
        await store.publish(order_created(), maxlen=3, approximate=False)
    paused.resume.set()

    try:
        result = await asyncio.wait_for(reading, timeout=5)
    except ReplayWindowExpiredError:
        result = None  # An explicit error is a correct answer.
    finally:
        await reader.close()
    if result is not None:
        # Otherwise the batch must continue right after the cursor, without a gap.
        assert [event.id for event in result][:3] == [event.id for event in events[2:5]]


@pytest.mark.asyncio
@pytest.mark.parametrize("cursor", [f"{2**63}-0", f"0-{2**63}"], ids=["milliseconds", "sequence"])
async def test_a_cursor_beyond_bigint_is_invalid(make_store: Any, cursor: str) -> None:
    store = await make_store()
    await store.publish(order_created())

    with pytest.raises(InvalidCursorError):
        await store.replay("orders", after=cursor, limit=10)
    with pytest.raises(InvalidCursorError):
        await store.read("orders", after=cursor, block_ms=None, limit=10)
    # The largest bigint is a valid cursor: ahead of every event, it is outside the history
    # rather than invalid.
    with pytest.raises(CursorOutsideHistoryError):
        await store.replay("orders", after=f"{2**63 - 1}-{2**63 - 1}", limit=10)


@pytest.mark.asyncio
async def test_latest_cursor_never_returns_a_position_that_is_not_committed(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store()
    committed = await store.publish(order_created())
    # A second store on the same tables, whose publish pauses once it has taken the next
    # position, before its transaction commits.
    paused = PausingPool(pool, store._next_id)
    publisher = PostgresEventStore(paused, table_prefix=store.table_prefix)
    publishing = asyncio.create_task(publisher.publish(order_created()))
    await asyncio.wait_for(paused.paused.wait(), timeout=5)

    try:
        assert await store.latest_cursor("orders") == committed.id
    finally:
        paused.resume.set()
    published = await asyncio.wait_for(publishing, timeout=5)
    assert await store.latest_cursor("orders") == published.id


@pytest.mark.asyncio
async def test_positions_keep_growing_when_the_database_clock_is_behind(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store()
    first = await store.publish(order_created())
    # As if the database clock had gone back an hour: the channel's last position is an
    # hour ahead of it.
    ahead = parse_stream_id(first.id)[0] + 3_600_000
    await pool.execute(
        "UPDATE " + store.table_prefix + "_channels SET last_ms = $1, last_seq = 5"
        " WHERE channel = $2",
        ahead,
        "orders",
    )
    second = await store.publish(order_created())

    assert second.id == f"{ahead}-6"


@pytest.mark.asyncio
async def test_a_waiting_read_needs_a_pool_of_two_connections() -> None:
    if not os.getenv("POSTGRES_URL"):
        pytest.skip("POSTGRES_URL not set")
    asyncpg = pytest.importorskip("asyncpg")
    small = await asyncpg.create_pool(os.environ["POSTGRES_URL"], min_size=1, max_size=1)
    store = PostgresEventStore(small, table_prefix=f"pg_{uuid4().hex[:12]}")
    try:
        await store.create_tables()
        published = await store.publish(order_created())
        # A read that does not wait needs one connection at a time.
        events = await store.read("orders", after="0-0", block_ms=None, limit=10)
        assert [event.id for event in events] == [published.id]
        # A read that waits keeps one connection listening and queries on another, so with
        # a pool of one it raises instead of waiting forever.
        with pytest.raises(StoreError):
            await asyncio.wait_for(
                store.read("orders", after=published.id, block_ms=50, limit=10),
                timeout=5,
            )
    finally:
        await store.close()
        tables = ", ".join(f"{store.table_prefix}_{name}" for name in TABLES)
        await small.execute("DROP TABLE IF EXISTS " + tables)
        await small.close()


# Idempotency rows and their cleanup (RR-IDEM-01)


async def count_event_ids(pool: Any, store: PostgresEventStore, *, expired: bool) -> int:
    condition = "expires_at <= now()" if expired else "expires_at IS NULL OR expires_at > now()"
    count: int = await pool.fetchval(
        "SELECT count(*) FROM " + store.table_prefix + "_event_ids WHERE " + condition
    )
    return count


async def add_expired_event_ids(pool: Any, store: PostgresEventStore, count: int) -> None:
    """Insert ``count`` rows whose deduplication window has ended."""
    await pool.execute(
        "INSERT INTO " + store.table_prefix + "_event_ids"
        " (event_id, channel, ms, seq, fingerprint, expires_at)"
        " SELECT 'expired-' || n, 'orders', n, 0, '', now() - interval '1 second'"
        " FROM generate_series(1, $1::integer) AS n",
        count,
    )


@pytest.mark.asyncio
async def test_expired_event_ids_are_deleted_in_batches_as_the_store_publishes(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store(idempotency=True)
    await add_expired_event_ids(pool, store, 1500)

    # The store's first idempotent publish deletes up to 1000 expired rows once it has
    # committed, and so does every 100th one after it.
    await store.publish(order_created(event_id="publish-1"))
    assert await count_event_ids(pool, store, expired=True) == 500
    for number in range(2, 101):
        await store.publish(order_created(event_id=f"publish-{number}"))
    assert await count_event_ids(pool, store, expired=True) == 500
    await store.publish(order_created(event_id="publish-101"))
    assert await count_event_ids(pool, store, expired=True) == 0
    assert await count_event_ids(pool, store, expired=False) == 101


@pytest.mark.asyncio
async def test_the_cleanup_keeps_every_event_id_still_in_its_window(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store(idempotency=True)
    # A second store on the same tables, whose event_ids never expire.
    forever_store = PostgresEventStore(
        pool, table_prefix=store.table_prefix, idempotency=True, idempotency_ttl_seconds=None
    )
    kept_event = order_created(event_id="kept")
    forever_event = order_created(event_id="forever")
    kept = await store.publish(kept_event)
    forever = await forever_store.publish(forever_event)
    await add_expired_event_ids(pool, store, 10)

    # A third store on the same tables: its first idempotent publish runs the cleanup.
    cleaner = PostgresEventStore(pool, table_prefix=store.table_prefix, idempotency=True)
    await cleaner.publish(order_created(event_id="trigger"))

    assert await count_event_ids(pool, store, expired=True) == 0
    # Duplicates of the rows still in their window are still detected.
    assert (await store.publish(kept_event)).id == kept.id
    assert (await forever_store.publish(forever_event)).id == forever.id


@pytest.mark.asyncio
async def test_an_event_id_publishes_again_once_its_window_ends(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store(idempotency=True)
    event = order_created(event_id="late-retry")
    first = await store.publish(event)
    # As if the window, a day by default, had passed.
    await pool.execute(
        "UPDATE " + store.table_prefix + "_event_ids"
        " SET expires_at = now() - interval '1 second' WHERE event_id = $1",
        "late-retry",
    )

    second = await store.publish(event)

    assert stream_id_gt(second.id, first.id)
    replayed = await store.replay("orders", after=None, limit=10)
    assert [item.event_id for item in replayed] == ["late-retry", "late-retry"]


@pytest.mark.asyncio
async def test_a_history_whose_events_were_deleted_is_outside_the_history(
    make_store: Any,
    pool: Any,
) -> None:
    store = await make_store()
    first, last = [await store.publish(order_created()) for _ in range(2)]
    await pool.execute("TRUNCATE " + store.table_prefix + "_events")

    # The channel's row still remembers the last position. A cursor before it has lost the
    # events after it (docs/design/cursor-scope.md, rule 2); the last position lost nothing.
    with pytest.raises(CursorOutsideHistoryError):
        await store.replay("orders", after=first.id, limit=10)
    assert await store.replay("orders", after=last.id, limit=10) == []
    # A cursor ahead of that position is outside the history too (rule 1).
    ahead = f"{parse_stream_id(last.id)[0] + 1}-0"
    with pytest.raises(CursorOutsideHistoryError):
        await store.replay("orders", after=ahead, limit=10)
