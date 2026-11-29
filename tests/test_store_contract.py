"""The contract that every event store keeps (docs/design/postgresql.md).

Each test runs against every store: the memory store always, Redis when REDIS_URL is set,
and PostgreSQL when POSTGRES_URL is set. Tests of store-specific details stay in each
store's own test file.
"""

from __future__ import annotations

import asyncio
import itertools
import os
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from replayrail.errors import (
    DuplicateEventConflictError,
    DuplicateEventError,
    InvalidCursorError,
    ReplayWindowExpiredError,
    StoreError,
)
from replayrail.events import NewEvent, ReplayEvent, stream_id_gt, validate_stream_cursor
from replayrail.stores.memory import MemoryEventStore
from replayrail.stores.postgres import PostgresEventStore
from replayrail.stores.redis import RedisStreamStore

# Builds a new, empty store of the kind under test, as a coroutine. Keyword arguments go
# to the store's constructor, such as idempotency=True.
StoreFactory = Callable[..., Awaitable[Any]]

CREATED_AT = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)


@pytest.fixture(params=["memory", "redis", "postgres"])
async def new_store(request: pytest.FixtureRequest) -> AsyncIterator[StoreFactory]:
    kind = request.param
    redis = None
    pool = None
    if kind == "redis":
        if not os.getenv("REDIS_URL"):
            pytest.skip("REDIS_URL not set")
        redis = pytest.importorskip("redis.asyncio")
    if kind == "postgres":
        if not os.getenv("POSTGRES_URL"):
            pytest.skip("POSTGRES_URL not set")
        asyncpg = pytest.importorskip("asyncpg")
        pool = await asyncpg.create_pool(os.environ["POSTGRES_URL"], min_size=1, max_size=5)
    stores: list[Any] = []
    orphan_clients: list[Any] = []

    async def factory(**options: Any) -> Any:
        if redis is not None:
            client = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
            try:
                store: Any = RedisStreamStore(
                    client, stream_prefix=f"contract-{uuid4().hex}", **options
                )
            except Exception:
                orphan_clients.append(client)
                raise
        elif pool is not None:
            store = PostgresEventStore(pool, table_prefix=f"contract_{uuid4().hex[:12]}", **options)
            await store.create_tables()
        else:
            store = MemoryEventStore(**options)
        stores.append(store)
        return store

    yield factory
    for store in stores:
        await store.close()
    for client in orphan_clients:
        await client.aclose()
    if pool is not None:
        for store in stores:
            await drop_tables(pool, store.table_prefix)
        await pool.close()


async def drop_tables(pool: Any, prefix: str) -> None:
    tables = ", ".join(f"{prefix}_{name}" for name in ("events", "channels", "event_ids"))
    await pool.execute("DROP TABLE IF EXISTS " + tables)


@pytest.fixture
async def store(new_store: StoreFactory) -> Any:
    return await new_store()


def new_event(channel: str = "orders", **fields: Any) -> NewEvent:
    fields.setdefault("type", "order.created")
    fields.setdefault("payload", {})
    return NewEvent(channel=channel, **fields)


def ids(events: list[ReplayEvent]) -> list[str]:
    return [event.id for event in events]


async def publish_many(store: Any, count: int, **options: Any) -> list[ReplayEvent]:
    return [await store.publish(new_event(), **options) for _ in range(count)]


# Publishing and replaying


@pytest.mark.asyncio
async def test_publish_returns_the_stored_event(store: Any) -> None:
    event = await store.publish(new_event(payload={"order_id": "ord_123"}))

    validate_stream_cursor(event.id)
    assert stream_id_gt(event.id, "0-0")
    assert event.channel == "orders"
    assert event.type == "order.created"
    assert event.payload == {"order_id": "ord_123"}


@pytest.mark.asyncio
async def test_replay_returns_events_in_publish_order(store: Any) -> None:
    published = await publish_many(store, 5)

    events = await store.replay("orders", after=None, limit=10)

    assert ids(events) == ids(published)
    assert all(stream_id_gt(later, earlier) for earlier, later in itertools.pairwise(ids(events)))


@pytest.mark.asyncio
async def test_replay_after_a_cursor_excludes_it(store: Any) -> None:
    first, second = await publish_many(store, 2)

    assert ids(await store.replay("orders", after=first.id, limit=10)) == [second.id]
    assert ids(await store.replay("orders", after="0-0", limit=10)) == [first.id, second.id]


@pytest.mark.asyncio
async def test_replay_returns_at_most_limit_events(store: Any) -> None:
    published = await publish_many(store, 3)

    assert ids(await store.replay("orders", after=None, limit=2)) == ids(published[:2])


@pytest.mark.asyncio
async def test_replay_after_the_live_cursor_returns_nothing(store: Any) -> None:
    await store.publish(new_event())

    assert await store.replay("orders", after="$", limit=10) == []


@pytest.mark.asyncio
async def test_channels_are_independent(store: Any) -> None:
    order = await store.publish(new_event("orders"))
    ticket = await store.publish(new_event("tickets"))

    assert ids(await store.replay("orders", after=None, limit=10)) == [order.id]
    assert ids(await store.read("tickets", after="0-0", block_ms=None, limit=10)) == [ticket.id]
    assert await store.latest_cursor("tickets") == ticket.id


@pytest.mark.asyncio
async def test_invalid_cursors_raise(store: Any) -> None:
    with pytest.raises(InvalidCursorError):
        await store.replay("orders", after="not-a-cursor", limit=10)
    with pytest.raises(InvalidCursorError):
        await store.read("orders", after="not-a-cursor", block_ms=None, limit=10)


@pytest.mark.asyncio
async def test_audit_fields_and_event_id_are_preserved(store: Any) -> None:
    published = await store.publish(
        new_event(
            payload={"order_id": "ord_123"},
            actor={"type": "waiter", "id": "usr_123"},
            metadata={"correlation_id": "req_abc123", "source": "test"},
            created_at=CREATED_AT,
            event_id="evt_123",
        )
    )
    [replayed] = await store.replay("orders", after=None, limit=10)

    for event in (published, replayed):
        assert event.actor == {"type": "waiter", "id": "usr_123"}
        assert event.metadata == {"correlation_id": "req_abc123", "source": "test"}
        assert event.created_at == CREATED_AT
        assert event.event_id == "evt_123"


@pytest.mark.asyncio
async def test_json_payload_values_round_trip(store: Any) -> None:
    payload = {
        "text": "ñandú ✓",
        "count": 3,
        "ratio": 0.5,
        "flag": True,
        "missing": None,
        "items": [1, {"nested": "x"}],
    }
    await store.publish(new_event(payload=payload))

    [event] = await store.replay("orders", after=None, limit=10)

    assert event.payload == payload


# Reading


@pytest.mark.asyncio
async def test_read_returns_waiting_events_at_once(store: Any) -> None:
    published = await publish_many(store, 2)

    events = await asyncio.wait_for(
        store.read("orders", after="0-0", block_ms=5000, limit=10), timeout=1
    )

    assert ids(events) == ids(published)


@pytest.mark.asyncio
async def test_read_returns_at_most_limit_events(store: Any) -> None:
    published = await publish_many(store, 3)

    events = await store.read("orders", after="0-0", block_ms=None, limit=2)

    assert ids(events) == ids(published[:2])


@pytest.mark.asyncio
async def test_read_without_block_ms_returns_at_once(store: Any) -> None:
    events = await asyncio.wait_for(
        store.read("orders", after="0-0", block_ms=None, limit=10), timeout=1
    )

    assert events == []


@pytest.mark.asyncio
async def test_read_with_block_ms_zero_waits_until_an_event_arrives(store: Any) -> None:
    reader = asyncio.create_task(store.read("orders", after="0-0", block_ms=0, limit=10))
    await asyncio.sleep(0.05)
    assert not reader.done()

    published = await store.publish(new_event())
    events = await asyncio.wait_for(reader, timeout=2)

    assert ids(events) == [published.id]


@pytest.mark.asyncio
async def test_read_with_block_ms_returns_nothing_after_the_timeout(store: Any) -> None:
    events = await asyncio.wait_for(
        store.read("orders", after="0-0", block_ms=20, limit=10), timeout=1
    )

    assert events == []


@pytest.mark.asyncio
async def test_read_after_the_live_cursor_returns_only_new_events(store: Any) -> None:
    await store.publish(new_event())
    reader = asyncio.create_task(store.read("orders", after="$", block_ms=2000, limit=10))
    await asyncio.sleep(0.05)

    published = await store.publish(new_event())
    events = await asyncio.wait_for(reader, timeout=3)

    assert ids(events) == [published.id]


@pytest.mark.asyncio
async def test_closing_the_store_ends_a_waiting_read(store: Any) -> None:
    reader = asyncio.create_task(store.read("orders", after="0-0", block_ms=0, limit=10))
    await asyncio.sleep(0.05)

    await store.close()

    with pytest.raises(StoreError):
        await asyncio.wait_for(reader, timeout=2)


# The newest cursor


@pytest.mark.asyncio
async def test_latest_cursor_of_an_empty_channel_is_zero(store: Any) -> None:
    assert await store.latest_cursor("orders") == "0-0"


@pytest.mark.asyncio
async def test_latest_cursor_is_the_newest_event_id(store: Any) -> None:
    *_, newest = await publish_many(store, 3)

    assert await store.latest_cursor("orders") == newest.id


# Retention


@pytest.mark.asyncio
async def test_maxlen_keeps_the_newest_events(store: Any) -> None:
    published = await publish_many(store, 5, maxlen=2, approximate=False)

    assert ids(await store.replay("orders", after=None, limit=10)) == ids(published[-2:])


@pytest.mark.asyncio
async def test_replay_after_a_trimmed_cursor_raises(store: Any) -> None:
    first, *_ = await publish_many(store, 3, maxlen=2, approximate=False)

    with pytest.raises(ReplayWindowExpiredError):
        await store.replay("orders", after=first.id, limit=10)


@pytest.mark.asyncio
async def test_read_after_a_trimmed_cursor_raises(store: Any) -> None:
    first, *_ = await publish_many(store, 3, maxlen=2, approximate=False)

    # With limit=2 the read returns a full batch; the Redis store checks retention only
    # on full batches.
    with pytest.raises(ReplayWindowExpiredError):
        await store.read("orders", after=first.id, block_ms=None, limit=2)


@pytest.mark.asyncio
async def test_a_trim_between_two_batches_raises_on_the_next_one(store: Any) -> None:
    await publish_many(store, 4, maxlen=10, approximate=False)
    first_batch = await store.replay("orders", after=None, limit=2)
    # Three more events with maxlen=3 trim every event of the first batch.
    await publish_many(store, 3, maxlen=3, approximate=False)

    with pytest.raises(ReplayWindowExpiredError):
        await store.replay("orders", after=first_batch[-1].id, limit=2)
    with pytest.raises(ReplayWindowExpiredError):
        await store.read("orders", after=first_batch[-1].id, block_ms=None, limit=2)


@pytest.mark.asyncio
async def test_a_partial_batch_after_the_oldest_retained_event(store: Any) -> None:
    published = await publish_many(store, 5, maxlen=3, approximate=False)
    oldest = published[2]

    rest = ids(published[3:])
    assert ids(await store.replay("orders", after=oldest.id, limit=10)) == rest
    assert ids(await store.read("orders", after=oldest.id, block_ms=None, limit=10)) == rest


@pytest.mark.asyncio
async def test_an_empty_batch_after_the_newest_event_of_a_trimmed_channel(store: Any) -> None:
    newest = (await publish_many(store, 5, maxlen=2, approximate=False))[-1]

    assert await store.replay("orders", after=newest.id, limit=10) == []
    assert await store.read("orders", after=newest.id, block_ms=None, limit=10) == []


# Idempotency by event_id


@pytest.mark.asyncio
async def test_without_idempotency_an_event_id_can_publish_twice(store: Any) -> None:
    event = new_event(event_id="evt_123")

    first = await store.publish(event)
    second = await store.publish(event)

    assert first.id != second.id
    assert ids(await store.replay("orders", after=None, limit=10)) == [first.id, second.id]


@pytest.mark.asyncio
async def test_idempotency_returns_the_stored_event_for_a_duplicate(
    new_store: StoreFactory,
) -> None:
    store = await new_store(idempotency=True)
    event = new_event(event_id="evt_123")

    first = await store.publish(event)
    second = await store.publish(event)

    assert second.id == first.id
    assert ids(await store.replay("orders", after=None, limit=10)) == [first.id]


@pytest.mark.asyncio
async def test_idempotency_can_raise_for_a_duplicate(new_store: StoreFactory) -> None:
    store = await new_store(idempotency=True, duplicate_policy="raise")
    event = new_event(event_id="evt_123")
    await store.publish(event)

    with pytest.raises(DuplicateEventError):
        await store.publish(event)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "change",
    [{"payload": {"order_id": "two"}}, {"channel": "tickets"}, {"type": "order.ready"}],
    ids=["payload", "channel", "type"],
)
async def test_idempotency_rejects_other_content_under_one_event_id(
    new_store: StoreFactory,
    change: dict[str, Any],
) -> None:
    store = await new_store(idempotency=True)
    original = {"payload": {"order_id": "one"}, "created_at": CREATED_AT, "event_id": "evt_123"}
    await store.publish(new_event(**original))

    with pytest.raises(DuplicateEventConflictError):
        await store.publish(new_event(**{**original, **change}))


@pytest.mark.asyncio
async def test_an_unknown_duplicate_policy_is_rejected(new_store: StoreFactory) -> None:
    with pytest.raises(ValueError):
        await new_store(duplicate_policy="invalid")


# Health


@pytest.mark.asyncio
async def test_healthcheck_reports_an_open_store(store: Any) -> None:
    assert await store.healthcheck() is True
