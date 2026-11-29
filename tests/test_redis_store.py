"""Redis-store details, mostly against a fake client. The tests at the end need a Redis
server, through REDIS_URL. The behaviors that every store shares are tested in
tests/test_store_contract.py."""

import asyncio
import json
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest

from replayrail.errors import (
    CursorOutsideHistoryError,
    DuplicateEventConflictError,
    DuplicateEventError,
    ReplayWindowExpiredError,
    StoreError,
)
from replayrail.events import NewEvent, datetime_to_wire, stream_id_gt
from replayrail.stores.redis import RedisStreamStore


class FakeRedis:
    def __init__(self) -> None:
        self.streams: dict[str, list[tuple[str, dict[str, str]]]] = {}
        self.idempotency: dict[str, str] = {}
        self.sequence = 0
        self.ping_called = False

    async def xadd(
        self,
        stream_key: str,
        fields: dict[str, str],
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> str:
        del approximate
        self.sequence += 1
        stream_id = f"{self.sequence}-0"
        stream = self.streams.setdefault(stream_key, [])
        stream.append((stream_id, dict(fields)))
        if maxlen is not None and len(stream) > maxlen:
            del stream[: len(stream) - maxlen]
        return stream_id

    async def eval(self, _script: str, _numkeys: int, *args: str) -> list[str]:
        stream_key = args[0]
        idempotency_key = args[1]
        maxlen = None if args[2] == "" else int(args[2])
        approximate = args[3] == "1"
        fingerprint = args[4]
        field_args = args[6:]
        if idempotency_key in self.idempotency:
            return ["existing", self.idempotency[idempotency_key]]
        fields = dict(zip(field_args[::2], field_args[1::2], strict=True))
        stream_id = await self.xadd(
            stream_key,
            fields,
            maxlen=maxlen,
            approximate=approximate,
        )
        value = json.dumps(
            {
                "stream_key": stream_key,
                "stream_id": stream_id,
                "fingerprint": fingerprint,
            },
            separators=(",", ":"),
        )
        self.idempotency[idempotency_key] = value
        return ["created", value]

    async def ping(self) -> bool:
        self.ping_called = True
        return True


class FailingPublishRedis:
    async def xadd(self, *_args: object, **_kwargs: object) -> str:
        raise RuntimeError("xadd failed")


class FailingReadRedis:
    async def xread(self, *_args: object, **_kwargs: object) -> list[object]:
        raise RuntimeError("xread failed")


def test_event_to_fields_includes_event_id() -> None:
    store = RedisStreamStore(FakeRedis())

    fields = store._event_to_fields(
        NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")
    )

    assert fields["event_id"] == "evt_123"


def test_redis_decode_falls_back_to_stream_id_when_event_id_missing() -> None:
    store = RedisStreamStore(FakeRedis())
    created_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)

    event = store._fields_to_event(
        "1-0",
        {
            "channel": "orders",
            "type": "order.created",
            "payload": "{}",
            "actor": "null",
            "metadata": "{}",
            "created_at": datetime_to_wire(created_at),
        },
    )

    assert event.event_id == "1-0"


@pytest.mark.asyncio
async def test_redis_store_default_idempotency_behavior_is_unchanged() -> None:
    client = FakeRedis()
    store = RedisStreamStore(client)
    event = NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")

    first = await store.publish(event)
    second = await store.publish(event)

    assert first.id != second.id
    assert len(client.streams["rr:orders"]) == 2


@pytest.mark.asyncio
async def test_redis_idempotency_first_publish_creates_event() -> None:
    client = FakeRedis()
    store = RedisStreamStore(client, idempotency=True)

    event = await store.publish(
        NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")
    )

    assert event.id == "1-0"
    assert len(client.streams["rr:orders"]) == 1


@pytest.mark.asyncio
async def test_redis_idempotency_duplicate_does_not_create_second_event() -> None:
    client = FakeRedis()
    store = RedisStreamStore(client, idempotency=True)
    event = NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")

    await store.publish(event)
    await store.publish(event)

    assert len(client.streams["rr:orders"]) == 1


@pytest.mark.asyncio
async def test_redis_idempotency_return_existing_returns_same_stream_id() -> None:
    store = RedisStreamStore(FakeRedis(), idempotency=True)
    event = NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")

    first = await store.publish(event)
    second = await store.publish(event)

    assert second.id == first.id


@pytest.mark.asyncio
async def test_redis_idempotency_duplicate_policy_raise_raises() -> None:
    store = RedisStreamStore(FakeRedis(), idempotency=True, duplicate_policy="raise")
    event = NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")

    await store.publish(event)

    with pytest.raises(DuplicateEventError):
        await store.publish(event)


@pytest.mark.asyncio
async def test_redis_idempotency_different_payload_conflicts() -> None:
    store = RedisStreamStore(FakeRedis(), idempotency=True)
    created_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    await store.publish(
        NewEvent(
            channel="orders",
            type="order.created",
            payload={"order_id": "one"},
            created_at=created_at,
            event_id="evt_123",
        )
    )

    with pytest.raises(DuplicateEventConflictError):
        await store.publish(
            NewEvent(
                channel="orders",
                type="order.created",
                payload={"order_id": "two"},
                created_at=created_at,
                event_id="evt_123",
            )
        )


@pytest.mark.asyncio
async def test_redis_idempotency_different_channel_conflicts() -> None:
    store = RedisStreamStore(FakeRedis(), idempotency=True)
    created_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    await store.publish(
        NewEvent(
            channel="orders",
            type="order.created",
            payload={},
            created_at=created_at,
            event_id="evt_123",
        )
    )

    with pytest.raises(DuplicateEventConflictError):
        await store.publish(
            NewEvent(
                channel="tickets",
                type="order.created",
                payload={},
                created_at=created_at,
                event_id="evt_123",
            )
        )


@pytest.mark.asyncio
async def test_redis_idempotency_different_event_type_conflicts() -> None:
    store = RedisStreamStore(FakeRedis(), idempotency=True)
    created_at = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    await store.publish(
        NewEvent(
            channel="orders",
            type="order.created",
            payload={},
            created_at=created_at,
            event_id="evt_123",
        )
    )

    with pytest.raises(DuplicateEventConflictError):
        await store.publish(
            NewEvent(
                channel="orders",
                type="order.ready",
                payload={},
                created_at=created_at,
                event_id="evt_123",
            )
        )


def test_redis_idempotency_ttl_validation() -> None:
    with pytest.raises(ValueError):
        RedisStreamStore(FakeRedis(), idempotency=True, idempotency_ttl_seconds=0)


def test_redis_invalid_duplicate_policy_raises() -> None:
    with pytest.raises(ValueError):
        RedisStreamStore(FakeRedis(), duplicate_policy="invalid")


@pytest.mark.asyncio
async def test_redis_healthcheck_calls_ping() -> None:
    client = FakeRedis()
    store = RedisStreamStore(client)

    assert await store.healthcheck() is True
    assert client.ping_called is True


@pytest.mark.asyncio
async def test_redis_publish_error_includes_event_id_context() -> None:
    store = RedisStreamStore(FailingPublishRedis())

    with pytest.raises(StoreError) as exc_info:
        await store.publish(
            NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")
        )

    assert exc_info.value.context["operation"] == "publish"
    assert exc_info.value.context["event_id"] == "evt_123"


@pytest.mark.asyncio
async def test_redis_read_error_includes_operation_context() -> None:
    store = RedisStreamStore(FailingReadRedis())

    with pytest.raises(StoreError) as exc_info:
        await store.read("orders", after="$", block_ms=0, limit=10)

    assert exc_info.value.context["operation"] == "read"
    assert exc_info.value.context["channel"] == "orders"
    assert exc_info.value.context["after"] == "$"


# Against a Redis server


@pytest.fixture
async def redis_client() -> AsyncIterator[Any]:
    if not os.getenv("REDIS_URL"):
        pytest.skip("REDIS_URL not set")
    redis = pytest.importorskip("redis.asyncio")
    client = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    try:
        yield client
    finally:
        await client.aclose()


class PausingRedis:
    """Delegates to a Redis client. Once, right after its first command returns, it waits
    for ``resume``, so that a test can act between two commands of the store."""

    _COMMANDS = frozenset({"eval", "evalsha", "xlen", "xrange", "xread", "xrevrange"})

    def __init__(self, client: Any) -> None:
        self._client = client
        self.paused = asyncio.Event()
        self.resume = asyncio.Event()

    def __getattr__(self, name: str) -> Any:
        attribute = getattr(self._client, name)
        if name not in self._COMMANDS:
            return attribute

        async def command(*args: Any, **kwargs: Any) -> Any:
            result = await attribute(*args, **kwargs)
            if not self.paused.is_set():
                self.paused.set()
                await self.resume.wait()
            return result

        return command


def order_created() -> NewEvent:
    return NewEvent(channel="orders", type="order.created", payload={})


@pytest.mark.asyncio
@pytest.mark.parametrize("operation", ["replay", "read"])
async def test_a_trim_between_the_retention_check_and_the_read_drops_nothing(
    redis_client: Any,
    operation: str,
) -> None:
    prefix = f"test-rr-{uuid4().hex}"
    store = RedisStreamStore(redis_client, stream_prefix=prefix)
    events = [await store.publish(order_created(), maxlen=5, approximate=False) for _ in range(5)]
    cursor = events[1].id
    # A second store on the same stream, whose client pauses once, right after its first
    # command. Where the retention check and the batch read are separate commands, the
    # trim below lands between them (RR-CUR-02).
    paused = PausingRedis(redis_client)
    reader = RedisStreamStore(paused, stream_prefix=prefix)
    if operation == "replay":
        reading = asyncio.create_task(reader.replay("orders", after=cursor, limit=10))
    else:
        reading = asyncio.create_task(reader.read("orders", after=cursor, block_ms=None, limit=10))
    await asyncio.wait_for(paused.paused.wait(), timeout=5)

    # With maxlen=3, two more events trim every event up to and including events[3].
    for _ in range(2):
        await store.publish(order_created(), maxlen=3, approximate=False)
    paused.resume.set()

    try:
        result = await asyncio.wait_for(reading, timeout=5)
    except ReplayWindowExpiredError:
        result = None  # An explicit error is a correct answer.
    if result is not None:
        # Otherwise the batch must continue right after the cursor, without a gap.
        assert [event.id for event in result][:3] == [event.id for event in events[2:5]]


@pytest.mark.asyncio
@pytest.mark.parametrize("deletion", ["xtrim", "del"])
async def test_a_history_deleted_outside_replayrail_is_outside_the_history(
    redis_client: Any,
    deletion: str,
) -> None:
    # A stream without entries has 0-0 as its newest position, so every position cursor
    # is ahead of it (docs/design/cursor-scope.md, rule 1).
    store = RedisStreamStore(redis_client, stream_prefix=f"test-rr-{uuid4().hex}")
    first, *_ = [await store.publish(order_created()) for _ in range(3)]
    if deletion == "xtrim":
        await redis_client.xtrim(store.stream_key("orders"), maxlen=0, approximate=False)
    else:
        await redis_client.delete(store.stream_key("orders"))

    with pytest.raises(CursorOutsideHistoryError):
        await store.replay("orders", after=first.id, limit=10)
    # read() trusts its cursor: the adapter always replays a client's cursor first.
    assert await store.read("orders", after=first.id, block_ms=None, limit=10) == []


@pytest.mark.asyncio
async def test_a_recreated_history_rejects_the_old_cursors(redis_client: Any) -> None:
    store = RedisStreamStore(redis_client, stream_prefix=f"test-rr-{uuid4().hex}")
    old = await store.publish(order_created())
    await redis_client.delete(store.stream_key("orders"))

    # While the new history is empty, the old cursor is ahead of it.
    with pytest.raises(CursorOutsideHistoryError):
        await store.replay("orders", after=old.id, limit=10)
    # Once it has events, positions from the clock make the old cursor older than all of
    # them, so it has expired.
    await asyncio.sleep(0.01)
    await store.publish(order_created())
    with pytest.raises(ReplayWindowExpiredError) as exc_info:
        await store.replay("orders", after=old.id, limit=10)
    assert exc_info.type is ReplayWindowExpiredError


@pytest.mark.asyncio
async def test_idempotency_keys_expire_after_their_ttl(redis_client: Any) -> None:
    store = RedisStreamStore(
        redis_client,
        stream_prefix=f"test-rr-{uuid4().hex}",
        idempotency=True,
        idempotency_ttl_seconds=60,
    )
    event = order_created()
    first = await store.publish(event)
    key = store._idempotency_key(event.event_id)
    assert 0 < await redis_client.ttl(key) <= 60

    # As if the 60 seconds had passed: the same event_id publishes a new event.
    await redis_client.pexpire(key, 1)
    await asyncio.sleep(0.05)
    second = await store.publish(event)

    assert stream_id_gt(second.id, first.id)


@pytest.mark.asyncio
async def test_idempotency_keys_without_a_ttl_never_expire(redis_client: Any) -> None:
    store = RedisStreamStore(
        redis_client,
        stream_prefix=f"test-rr-{uuid4().hex}",
        idempotency=True,
        idempotency_ttl_seconds=None,
    )
    event = order_created()
    await store.publish(event)

    assert await redis_client.ttl(store._idempotency_key(event.event_id)) == -1
