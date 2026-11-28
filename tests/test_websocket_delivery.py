"""Delivery tests that drive ReplayRailWebSocket.subscribe() with a fake WebSocket.

The xfail tests describe the WebSocket contract agreed for ReplayRail 0.2.x and fail until
the integration implements it:

- live reads never resume from "$", so an event published between two reads is delivered;
- a cursor that falls out of retention during live reads closes the connection with 4410;
- a store failure closes the connection with 1011 and still raises WebSocketDeliveryError,
  so the server can log it.
"""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest

from replayrail import ReplayRail, ReplayRailConfig
from replayrail.errors import StoreError, WebSocketDeliveryError
from replayrail.events import NewEvent, ReplayEvent
from replayrail.integrations.fastapi import ReplayRailWebSocket
from replayrail.stores.memory import MemoryEventStore
from replayrail.stores.redis import RedisStreamStore

# RFC 6455: a control frame carries at most 125 bytes, 2 of them the close code.
MAX_CLOSE_REASON_BYTES = 123


class ClientDisconnect(Exception):
    """Named like Starlette's exception, so subscribe() treats it as a client disconnect."""


class FakeWebSocket:
    def __init__(self) -> None:
        self.query_params: dict[str, str] = {}
        self.sent: list[dict[str, Any]] = []
        self.closed: list[tuple[int, str | None]] = []

    async def accept(self) -> None:
        return None

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed.append((code, reason))


class ReadHookStore:
    """Delegates to a real store and runs hooks around each read.

    The read that follows the first ``reads`` reads raises ClientDisconnect, which ends
    subscribe() the same way a client disconnect does.
    """

    def __init__(self, inner: Any, *, reads: int) -> None:
        self.inner = inner
        self.reads = reads
        self.read_cursors: list[str] = []

    def __getattr__(self, name: str) -> Any:
        return getattr(self.inner, name)

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        self.read_cursors.append(after)
        number = len(self.read_cursors)
        if number > self.reads:
            raise ClientDisconnect
        await self.before_read(number)
        events: list[ReplayEvent] = await self.inner.read(
            channel,
            after=after,
            block_ms=block_ms,
            limit=limit,
        )
        await self.after_read(number, events)
        return events

    async def before_read(self, number: int) -> None:
        del number

    async def after_read(self, number: int, events: list[ReplayEvent]) -> None:
        del number, events


class PublishAfterFirstEmptyRead(ReadHookStore):
    """Publishes one event right after the first read comes back empty."""

    def __init__(self, inner: Any, event: NewEvent) -> None:
        super().__init__(inner, reads=2)
        self.event = event

    async def after_read(self, number: int, events: list[ReplayEvent]) -> None:
        if number == 1 and not events:
            await self.inner.publish(self.event)


class TrimBeforeFirstRead(ReadHookStore):
    """Before the first read, publishes enough events to trim the subscriber's cursor."""

    def __init__(self, inner: Any, *, channel: str, count: int, maxlen: int) -> None:
        super().__init__(inner, reads=1)
        self.channel = channel
        self.count = count
        self.maxlen = maxlen

    async def before_read(self, number: int) -> None:
        if number != 1:
            return
        for index in range(self.count):
            await self.inner.publish(
                NewEvent(channel=self.channel, type="order.created", payload={"n": index}),
                maxlen=self.maxlen,
            )


class FailingReplayStore(MemoryEventStore):
    async def replay(
        self,
        channel: str,
        *,
        after: str | None,
        limit: int,
    ) -> list[ReplayEvent]:
        del after, limit
        raise StoreError("replay failed", operation="replay", channel=channel)


class FailingReadStore(MemoryEventStore):
    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        del after, block_ms, limit
        raise StoreError("read failed", operation="read", channel=channel)


@pytest.fixture
async def redis_event_store() -> AsyncIterator[RedisStreamStore]:
    if not os.getenv("REDIS_URL"):
        pytest.skip("REDIS_URL not set")
    redis = pytest.importorskip("redis.asyncio")
    client = redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
    store = RedisStreamStore(client, stream_prefix=f"test-rr-{uuid4().hex}")
    try:
        yield store
    finally:
        await store.close()


def make_rail(store: Any) -> ReplayRail:
    return ReplayRail(
        store,
        config=ReplayRailConfig(websocket_read_block_ms=10, websocket_batch_size=10),
    )


def close_codes(websocket: FakeWebSocket) -> list[int]:
    return [code for code, _reason in websocket.closed]


def assert_close_reasons_fit(websocket: FakeWebSocket) -> None:
    for _code, reason in websocket.closed:
        assert reason
        assert len(reason.encode("utf-8")) <= MAX_CLOSE_REASON_BYTES


def order_created() -> NewEvent:
    return NewEvent(channel="orders", type="order.created", payload={"order_id": "ord_123"})


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="the live loop reads from '$' again after an empty read and misses the event",
)
async def test_event_published_between_reads_is_delivered_with_memory_store() -> None:
    store = PublishAfterFirstEmptyRead(MemoryEventStore(), order_created())
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="the live loop calls XREAD with '$' again after an empty read and misses the event",
)
async def test_event_published_between_reads_is_delivered_with_redis_store(
    redis_event_store: RedisStreamStore,
) -> None:
    store = PublishAfterFirstEmptyRead(redis_event_store, order_created())
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=WebSocketDeliveryError,
    reason="a cursor trimmed during live reads ends in WebSocketDeliveryError, not a 4410 close",
)
async def test_cursor_trimmed_during_live_reads_closes_with_4410() -> None:
    store = TrimBeforeFirstRead(MemoryEventStore(), channel="orders", count=3, maxlen=2)
    rail = make_rail(store)
    first = await rail.publish(channel="orders", event_type="order.created", payload={})
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders", last_event_id=first.id)

    assert close_codes(websocket) == [4410]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=StoreError,
    reason="a store failure during the initial replay escapes subscribe() without a 1011 close",
)
async def test_store_failure_during_initial_replay_closes_with_1011() -> None:
    websocket = FakeWebSocket()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReplayStore())).subscribe(
            websocket,
            channel="orders",
            last_event_id="0-0",
        )

    assert close_codes(websocket) == [1011]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
@pytest.mark.xfail(
    strict=True,
    raises=AssertionError,
    reason="a store failure during live reads raises WebSocketDeliveryError without a 1011 close",
)
async def test_store_failure_during_live_reads_closes_with_1011() -> None:
    websocket = FakeWebSocket()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReadStore())).subscribe(
            websocket,
            channel="orders",
        )

    assert close_codes(websocket) == [1011]
    assert_close_reasons_fit(websocket)
