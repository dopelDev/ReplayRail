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
from replayrail.errors import StoreError
from replayrail.events import NewEvent, stream_id_gt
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
