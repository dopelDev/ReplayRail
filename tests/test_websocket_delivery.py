"""Delivery tests that drive ReplayRailWebSocket.subscribe() with a fake WebSocket.

They cover the WebSocket contract agreed for ReplayRail 0.2.x:

- live reads never resume from "$", so an event published between two reads is delivered;
- a cursor that falls out of retention during live reads closes the connection with 4410;
- a store failure closes the connection with 1011 and still raises WebSocketDeliveryError,
  so the server can log it.
"""

from __future__ import annotations

import asyncio
import os
from collections.abc import AsyncIterator
from typing import Any
from uuid import uuid4

import pytest

from replayrail import (
    Closed,
    Delivered,
    Failed,
    ReplayRail,
    ReplayRailConfig,
    ReplayRailObserver,
    Subscribed,
    Unsubscribed,
)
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
        self.accept_calls = 0
        self.sent: list[dict[str, Any]] = []
        self.closed: list[tuple[int, str | None]] = []

    async def accept(self) -> None:
        self.accept_calls += 1

    async def send_json(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self, code: int = 1000, reason: str | None = None) -> None:
        self.closed.append((code, reason))


class PublishOnAcceptWebSocket(FakeWebSocket):
    """Publishes an event while the connection is being accepted."""

    def __init__(self, rail: ReplayRail) -> None:
        super().__init__()
        self.rail = rail

    async def accept(self) -> None:
        await super().accept()
        await self.rail.publish(channel="orders", event_type="order.created", payload={})


class ScriptedReceiveWebSocket(FakeWebSocket):
    """A fake WebSocket whose receive() returns the client messages put in ``incoming``."""

    def __init__(self) -> None:
        super().__init__()
        self.incoming: asyncio.Queue[dict[str, Any]] = asyncio.Queue()

    async def receive(self) -> dict[str, Any]:
        return await self.incoming.get()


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


class WithoutLatestCursor(ReadHookStore):
    """Hides latest_cursor(), like a third-party store written before it existed."""

    def __getattr__(self, name: str) -> Any:
        if name == "latest_cursor":
            raise AttributeError(name)
        return super().__getattr__(name)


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


class FailingLatestCursorStore(MemoryEventStore):
    async def latest_cursor(self, channel: str) -> str:
        raise StoreError("latest cursor lookup failed", operation="latest_cursor", channel=channel)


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


def make_rail(store: Any, observer: ReplayRailObserver | None = None, **config: Any) -> ReplayRail:
    settings: dict[str, Any] = {"websocket_read_block_ms": 10, "websocket_batch_size": 10}
    settings.update(config)
    return ReplayRail(store, config=ReplayRailConfig(**settings), observer=observer)


class PublishBeforeRead(ReadHookStore):
    """Publishes events right before the given reads and keeps what it published."""

    def __init__(self, inner: Any, *, reads: int, before: dict[int, list[NewEvent]]) -> None:
        super().__init__(inner, reads=reads)
        self.before = before
        self.published: list[ReplayEvent] = []

    async def before_read(self, number: int) -> None:
        for event in self.before.get(number, []):
            self.published.append(await self.inner.publish(event))


def summary(websocket: FakeWebSocket) -> list[str]:
    """Each sent message as "event:<id>" or "<control>:<cursor or code>", in order."""
    lines = []
    for message in websocket.sent:
        if "control" in message:
            detail = message.get("cursor", message.get("code"))
            lines.append(f"{message['control']}:{detail}")
        else:
            lines.append(f"event:{message['id']}")
    return lines


def with_control(websocket: FakeWebSocket) -> FakeWebSocket:
    websocket.query_params["control"] = "1"
    return websocket


def close_codes(websocket: FakeWebSocket) -> list[int]:
    return [code for code, _reason in websocket.closed]


def assert_close_reasons_fit(websocket: FakeWebSocket) -> None:
    for _code, reason in websocket.closed:
        assert reason
        assert len(reason.encode("utf-8")) <= MAX_CLOSE_REASON_BYTES


def order_created() -> NewEvent:
    return NewEvent(channel="orders", type="order.created", payload={"order_id": "ord_123"})


async def wait_for_reads(store: ReadHookStore, count: int) -> None:
    for _ in range(200):
        if len(store.read_cursors) >= count:
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"expected {count} reads, got {len(store.read_cursors)}")


@pytest.mark.asyncio
async def test_event_published_between_reads_is_delivered_with_memory_store() -> None:
    store = PublishAfterFirstEmptyRead(MemoryEventStore(), order_created())
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
async def test_event_published_between_reads_is_delivered_with_redis_store(
    redis_event_store: RedisStreamStore,
) -> None:
    store = PublishAfterFirstEmptyRead(redis_event_store, order_created())
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
async def test_cursor_trimmed_during_live_reads_closes_with_4410() -> None:
    store = TrimBeforeFirstRead(MemoryEventStore(), channel="orders", count=3, maxlen=2)
    rail = make_rail(store)
    first = await rail.publish(channel="orders", event_type="order.created", payload={})
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders", last_event_id=first.id)

    assert close_codes(websocket) == [4410]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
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
async def test_store_failure_during_live_reads_closes_with_1011() -> None:
    websocket = FakeWebSocket()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReadStore())).subscribe(
            websocket,
            channel="orders",
        )

    assert close_codes(websocket) == [1011]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
async def test_store_without_latest_cursor_starts_live_reads_from_dollar() -> None:
    store = WithoutLatestCursor(MemoryEventStore(), reads=1)
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert store.read_cursors[0] == "$"
    assert websocket.closed == []


@pytest.mark.asyncio
async def test_event_published_while_accepting_is_delivered() -> None:
    store = ReadHookStore(MemoryEventStore(), reads=1)
    rail = make_rail(store)
    websocket = PublishOnAcceptWebSocket(rail)

    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]


@pytest.mark.asyncio
async def test_store_failure_before_accepting_still_closes_with_1011() -> None:
    websocket = FakeWebSocket()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingLatestCursorStore())).subscribe(
            websocket,
            channel="orders",
        )

    assert websocket.accept_calls == 1
    assert close_codes(websocket) == [1011]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
async def test_idle_subscription_stops_reading_when_the_client_disconnects() -> None:
    store = ReadHookStore(MemoryEventStore(), reads=1000)
    websocket = ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(
        ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")
    )
    await wait_for_reads(store, 2)

    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1001})
    await asyncio.wait_for(subscription, timeout=1)
    reads_at_disconnect = len(store.read_cursors)
    await asyncio.sleep(0.05)

    assert len(store.read_cursors) == reads_at_disconnect
    assert websocket.closed == []


@pytest.mark.asyncio
async def test_memory_live_reads_with_block_ms_zero_wait_for_events() -> None:
    # Each read waits until an event arrives. If a read returned at once instead, the
    # reads would spin without yielding until the hook ends the subscription.
    store = ReadHookStore(MemoryEventStore(), reads=50)
    websocket = ScriptedReceiveWebSocket()
    rail = make_rail(store, websocket_read_block_ms=0)
    subscription = asyncio.create_task(
        ReplayRailWebSocket(rail).subscribe(websocket, channel="orders")
    )
    await wait_for_reads(store, 1)

    published = await store.inner.publish(order_created())
    for _ in range(100):
        if websocket.sent:
            break
        await asyncio.sleep(0.01)
    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.wait_for(subscription, timeout=1)

    assert summary(websocket) == [f"event:{published.id}"]
    assert len(store.read_cursors) == 2


@pytest.mark.asyncio
async def test_client_messages_do_not_end_the_subscription() -> None:
    store = ReadHookStore(MemoryEventStore(), reads=1000)
    websocket = ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(
        ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")
    )
    await wait_for_reads(store, 1)

    await websocket.incoming.put({"type": "websocket.receive", "text": "hello"})
    await wait_for_reads(store, len(store.read_cursors) + 2)
    assert not subscription.done()

    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.wait_for(subscription, timeout=1)


@pytest.mark.asyncio
async def test_control_messages_are_off_by_default() -> None:
    inner = MemoryEventStore()
    first = await inner.publish(order_created())
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1))).subscribe(
        websocket,
        channel="orders",
        last_event_id="0-0",
    )

    assert summary(websocket) == [f"event:{first.id}"]


@pytest.mark.asyncio
async def test_control_query_parameter_other_than_1_keeps_them_off() -> None:
    inner = MemoryEventStore()
    first = await inner.publish(order_created())
    websocket = FakeWebSocket()
    websocket.query_params["control"] = "true"

    await ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1))).subscribe(
        websocket,
        channel="orders",
        last_event_id="0-0",
    )

    assert summary(websocket) == [f"event:{first.id}"]


@pytest.mark.asyncio
async def test_replay_complete_follows_a_backlog_larger_than_one_batch() -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(3)]
    store = PublishBeforeRead(inner, reads=2, before={2: [order_created()]})
    websocket = with_control(FakeWebSocket())

    rail = make_rail(store, default_replay_limit=2, websocket_batch_size=2)
    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [
        *(f"event:{event.id}" for event in backlog),
        f"replay_complete:{backlog[-1].id}",
        f"event:{store.published[0].id}",
    ]


@pytest.mark.asyncio
async def test_replay_complete_separates_backlog_and_newer_events_in_one_batch() -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(2)]
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})
    websocket = with_control(FakeWebSocket())

    rail = make_rail(store, default_replay_limit=1, websocket_batch_size=2)
    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [
        f"event:{backlog[0].id}",
        f"event:{backlog[1].id}",
        f"replay_complete:{backlog[1].id}",
        f"event:{store.published[0].id}",
    ]


@pytest.mark.asyncio
async def test_replay_complete_comes_first_on_a_live_start() -> None:
    inner = MemoryEventStore()
    existing = await inner.publish(order_created())
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})
    websocket = with_control(FakeWebSocket())

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert summary(websocket) == [
        f"replay_complete:{existing.id}",
        f"event:{store.published[0].id}",
    ]


@pytest.mark.asyncio
async def test_replay_complete_on_an_empty_channel_with_an_earliest_start() -> None:
    websocket = with_control(FakeWebSocket())
    store = ReadHookStore(MemoryEventStore(), reads=1)

    rail = make_rail(store, default_start_position="earliest")
    await ReplayRailWebSocket(rail).subscribe(websocket, channel="orders")

    assert summary(websocket) == ["replay_complete:0-0"]


@pytest.mark.asyncio
async def test_replay_complete_when_last_event_id_is_already_the_newest() -> None:
    inner = MemoryEventStore()
    newest = await inner.publish(order_created())
    websocket = with_control(FakeWebSocket())

    await ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1))).subscribe(
        websocket,
        channel="orders",
        last_event_id=newest.id,
    )

    assert summary(websocket) == [f"replay_complete:{newest.id}"]


@pytest.mark.asyncio
async def test_replay_complete_cursor_is_null_on_a_live_start_without_latest_cursor() -> None:
    websocket = with_control(FakeWebSocket())
    store = WithoutLatestCursor(MemoryEventStore(), reads=1)

    await ReplayRailWebSocket(make_rail(store)).subscribe(websocket, channel="orders")

    assert summary(websocket) == ["replay_complete:None"]


@pytest.mark.asyncio
async def test_closing_precedes_a_4400_close() -> None:
    websocket = with_control(FakeWebSocket())

    await ReplayRailWebSocket(make_rail(MemoryEventStore())).subscribe(
        websocket,
        channel="orders",
        last_event_id="not-a-cursor",
    )

    assert websocket.sent == [{"control": "closing", "code": 4400, "reason": "invalid_cursor"}]
    assert websocket.closed == [(4400, "invalid_cursor")]


@pytest.mark.asyncio
async def test_closing_precedes_a_4410_close_without_replay_complete() -> None:
    inner = MemoryEventStore()
    first = await inner.publish(order_created(), maxlen=2)
    for _ in range(2):
        await inner.publish(order_created(), maxlen=2)
    websocket = with_control(FakeWebSocket())

    await ReplayRailWebSocket(make_rail(inner)).subscribe(
        websocket,
        channel="orders",
        last_event_id=first.id,
    )

    assert summary(websocket) == ["closing:4410"]
    assert websocket.closed == [(4410, "replay_window_expired")]


@pytest.mark.asyncio
async def test_closing_precedes_a_1011_close() -> None:
    websocket = with_control(FakeWebSocket())

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReplayStore())).subscribe(
            websocket,
            channel="orders",
            last_event_id="0-0",
        )

    assert websocket.sent == [{"control": "closing", "code": 1011, "reason": "store_error"}]
    assert websocket.closed == [(1011, "store_error")]


@pytest.mark.asyncio
async def test_no_closing_message_without_control_messages() -> None:
    websocket = FakeWebSocket()

    await ReplayRailWebSocket(make_rail(MemoryEventStore())).subscribe(
        websocket,
        channel="orders",
        last_event_id="not-a-cursor",
    )

    assert websocket.sent == []
    assert websocket.closed == [(4400, "invalid_cursor")]


@pytest.mark.asyncio
async def test_control_messages_argument_overrides_the_query_parameter() -> None:
    inner = MemoryEventStore()
    existing = await inner.publish(order_created())

    forced_off = with_control(FakeWebSocket())
    await ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1))).subscribe(
        forced_off,
        channel="orders",
        control_messages=False,
    )
    forced_on = FakeWebSocket()
    await ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1))).subscribe(
        forced_on,
        channel="orders",
        control_messages=True,
    )

    assert summary(forced_off) == []
    assert summary(forced_on) == [f"replay_complete:{existing.id}"]


class CountingStore(MemoryEventStore):
    """Records the store calls a subscription makes before reading."""

    def __init__(self) -> None:
        super().__init__()
        self.calls: list[str] = []

    async def latest_cursor(self, channel: str) -> str:
        self.calls.append("latest_cursor")
        return await super().latest_cursor(channel)

    async def replay(self, channel: str, *, after: str | None, limit: int) -> list[ReplayEvent]:
        self.calls.append("replay")
        return await super().replay(channel, after=after, limit=limit)


class RecordingAuthorize:
    """An authorize hook that always answers ``allowed`` and records its calls."""

    def __init__(self, *, allowed: bool) -> None:
        self.allowed = allowed
        self.calls: list[tuple[Any, str]] = []

    def __call__(self, websocket: Any, channel: str) -> bool:
        self.calls.append((websocket, channel))
        return self.allowed


@pytest.mark.asyncio
async def test_authorize_true_lets_the_subscription_run() -> None:
    inner = MemoryEventStore()
    first = await inner.publish(order_created())
    authorize = RecordingAuthorize(allowed=True)
    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(make_rail(ReadHookStore(inner, reads=1)), authorize=authorize)
    await adapter.subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [f"event:{first.id}"]
    assert authorize.calls == [(websocket, "orders")]


@pytest.mark.asyncio
async def test_authorize_false_closes_with_4403_without_touching_the_store() -> None:
    store = CountingStore()
    websocket = with_control(FakeWebSocket())

    adapter = ReplayRailWebSocket(make_rail(store), authorize=RecordingAuthorize(allowed=False))
    await adapter.subscribe(websocket, channel="orders")

    assert websocket.accept_calls == 1
    assert websocket.sent == [{"control": "closing", "code": 4403, "reason": "forbidden"}]
    assert websocket.closed == [(4403, "forbidden")]
    assert store.calls == []


@pytest.mark.asyncio
async def test_async_authorize_is_awaited() -> None:
    async def deny(websocket: Any, channel: str) -> bool:
        del websocket, channel
        return False

    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(make_rail(MemoryEventStore()), authorize=deny)
    await adapter.subscribe(websocket, channel="orders")

    assert websocket.closed == [(4403, "forbidden")]


@pytest.mark.asyncio
async def test_authorize_error_closes_with_1011() -> None:
    def broken(websocket: Any, channel: str) -> bool:
        del websocket, channel
        raise RuntimeError("authorization backend unavailable")

    websocket = with_control(FakeWebSocket())

    adapter = ReplayRailWebSocket(make_rail(MemoryEventStore()), authorize=broken)
    with pytest.raises(WebSocketDeliveryError):
        await adapter.subscribe(websocket, channel="orders")

    assert websocket.sent == [{"control": "closing", "code": 1011, "reason": "internal_error"}]
    assert websocket.closed == [(1011, "internal_error")]


@pytest.mark.asyncio
async def test_authorize_is_not_called_for_an_invalid_channel() -> None:
    authorize = RecordingAuthorize(allowed=True)
    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(make_rail(MemoryEventStore()), authorize=authorize)
    await adapter.subscribe(websocket, channel="orders!")

    assert websocket.closed == [(4400, "invalid_channel")]
    assert authorize.calls == []


class WebSocketObserver(ReplayRailObserver):
    """Records every observation a subscription reports, in order."""

    def __init__(self) -> None:
        self.observations: list[Any] = []

    def subscribed(self, subscribed: Subscribed) -> None:
        self.observations.append(subscribed)

    def delivered(self, delivered: Delivered) -> None:
        self.observations.append(delivered)

    def closed(self, closed: Closed) -> None:
        self.observations.append(closed)

    def unsubscribed(self, unsubscribed: Unsubscribed) -> None:
        self.observations.append(unsubscribed)

    def failed(self, failed: Failed) -> None:
        self.observations.append(failed)

    def kinds(self) -> list[str]:
        return [type(observation).__name__ for observation in self.observations]

    def replay_flags(self) -> list[bool]:
        return [item.replay for item in self.observations if isinstance(item, Delivered)]


class PublishWithoutLatestCursor(PublishBeforeRead):
    """PublishBeforeRead over a store that has no latest_cursor()."""

    def __getattr__(self, name: str) -> Any:
        if name == "latest_cursor":
            raise AttributeError(name)
        return super().__getattr__(name)


@pytest.mark.asyncio
async def test_live_subscription_reports_subscribed_delivered_and_unsubscribed() -> None:
    observer = WebSocketObserver()
    store = PublishBeforeRead(MemoryEventStore(), reads=1000, before={1: [order_created()]})
    # The client disconnects through receive(), as in production, so no read() fails.
    websocket = ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(
        ReplayRailWebSocket(make_rail(store, observer)).subscribe(websocket, channel="orders")
    )
    for _ in range(200):
        if "Delivered" in observer.kinds():
            break
        await asyncio.sleep(0.01)

    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1000})
    await asyncio.wait_for(subscription, timeout=1)

    assert observer.kinds() == ["Subscribed", "Delivered", "Unsubscribed"]
    subscribed, delivered, unsubscribed = observer.observations
    assert subscribed == Subscribed("orders", live=True)
    assert delivered.event == store.published[0]
    assert delivered.replay is False
    assert 0 <= delivered.latency_seconds < 5
    assert unsubscribed == Unsubscribed("orders")


@pytest.mark.asyncio
async def test_delivered_marks_the_backlog_as_replay_and_newer_events_as_live() -> None:
    observer = WebSocketObserver()
    inner = MemoryEventStore()
    await inner.publish(order_created())
    await inner.publish(order_created())
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})

    await ReplayRailWebSocket(make_rail(store, observer)).subscribe(
        FakeWebSocket(),
        channel="orders",
        last_event_id="0-0",
    )

    assert observer.observations[0] == Subscribed("orders", live=False)
    assert observer.replay_flags() == [True, True, False]


@pytest.mark.asyncio
async def test_without_latest_cursor_only_the_initial_replay_counts_as_replay() -> None:
    observer = WebSocketObserver()
    inner = MemoryEventStore()
    await inner.publish(order_created())
    store = PublishWithoutLatestCursor(inner, reads=1, before={1: [order_created()]})

    await ReplayRailWebSocket(make_rail(store, observer)).subscribe(
        FakeWebSocket(),
        channel="orders",
        last_event_id="0-0",
    )

    assert observer.replay_flags() == [True, False]


@pytest.mark.asyncio
async def test_rejections_before_delivery_report_only_closed() -> None:
    observer = WebSocketObserver()
    rail = make_rail(MemoryEventStore(), observer)

    await ReplayRailWebSocket(rail).subscribe(FakeWebSocket(), channel="orders!")
    denied = ReplayRailWebSocket(rail, authorize=RecordingAuthorize(allowed=False))
    await denied.subscribe(FakeWebSocket(), channel="orders")

    assert observer.observations == [
        Closed("orders!", 4400, "invalid_channel"),
        Closed("orders", 4403, "forbidden"),
    ]


@pytest.mark.asyncio
async def test_a_close_during_delivery_reports_closed_then_unsubscribed() -> None:
    observer = WebSocketObserver()
    inner = MemoryEventStore()
    first = await inner.publish(order_created(), maxlen=2)
    for _ in range(2):
        await inner.publish(order_created(), maxlen=2)

    await ReplayRailWebSocket(make_rail(inner, observer)).subscribe(
        FakeWebSocket(),
        channel="orders",
        last_event_id=first.id,
    )

    assert observer.observations == [
        Subscribed("orders", live=False),
        Closed("orders", 4410, "replay_window_expired"),
        Unsubscribed("orders"),
    ]


@pytest.mark.asyncio
async def test_a_store_failure_reports_failed_once_then_closed_and_unsubscribed() -> None:
    observer = WebSocketObserver()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReadStore(), observer)).subscribe(
            FakeWebSocket(),
            channel="orders",
        )

    assert observer.kinds() == ["Subscribed", "Failed", "Closed", "Unsubscribed"]
    assert observer.observations[1].operation == "read"
    assert observer.observations[2] == Closed("orders", 1011, "store_error")


@pytest.mark.asyncio
async def test_an_observer_adds_one_cursor_lookup_to_replay_starts() -> None:
    plain = CountingStore()
    observed = CountingStore()

    for store, observer in ((plain, None), (observed, WebSocketObserver())):
        rail = make_rail(ReadHookStore(store, reads=0), observer)
        await ReplayRailWebSocket(rail).subscribe(
            FakeWebSocket(),
            channel="orders",
            last_event_id="0-0",
        )

    assert plain.calls == ["replay"]
    assert observed.calls == ["latest_cursor", "replay"]
