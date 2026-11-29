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
from collections.abc import AsyncIterator, Awaitable, Callable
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
from replayrail.errors import (
    InvalidCursorError,
    ReplayRailError,
    StoreError,
    WebSocketDeliveryError,
)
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


# Runs a test with fanout on (the default) and off, so both delivery paths keep the
# same contract.
both_modes = pytest.mark.parametrize("fanout", [True, False], ids=["fanout", "alone"])

# Stores without latest_cursor() are deprecated until ReplayRail 0.4.0 requires the method;
# the tests of their behavior until then ignore that warning.
LEGACY_STORE = pytest.mark.filterwarnings(
    "ignore:an event store without latest_cursor:DeprecationWarning"
)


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
@both_modes
async def test_event_published_between_reads_is_delivered_with_memory_store(fanout: bool) -> None:
    store = PublishAfterFirstEmptyRead(MemoryEventStore(), order_created())
    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(make_rail(store), fanout=fanout)
    await adapter.subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
@both_modes
async def test_event_published_between_reads_is_delivered_with_redis_store(
    redis_event_store: RedisStreamStore,
    fanout: bool,
) -> None:
    store = PublishAfterFirstEmptyRead(redis_event_store, order_created())
    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(make_rail(store), fanout=fanout)
    await adapter.subscribe(websocket, channel="orders")

    assert [event["type"] for event in websocket.sent] == ["order.created"]
    assert "$" not in store.read_cursors[1:]


@pytest.mark.asyncio
@both_modes
async def test_cursor_trimmed_during_live_reads_closes_with_4410(fanout: bool) -> None:
    store = TrimBeforeFirstRead(MemoryEventStore(), channel="orders", count=3, maxlen=2)
    rail = make_rail(store)
    first = await rail.publish(channel="orders", event_type="order.created", payload={})
    websocket = FakeWebSocket()

    adapter = ReplayRailWebSocket(rail, fanout=fanout)
    await adapter.subscribe(websocket, channel="orders", last_event_id=first.id)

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
@both_modes
async def test_store_failure_during_live_reads_closes_with_1011(fanout: bool) -> None:
    websocket = FakeWebSocket()

    with pytest.raises(WebSocketDeliveryError):
        await ReplayRailWebSocket(make_rail(FailingReadStore()), fanout=fanout).subscribe(
            websocket,
            channel="orders",
        )

    assert close_codes(websocket) == [1011]
    assert_close_reasons_fit(websocket)


@pytest.mark.asyncio
@LEGACY_STORE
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
@both_modes
async def test_idle_subscription_stops_reading_when_the_client_disconnects(fanout: bool) -> None:
    store = ReadHookStore(MemoryEventStore(), reads=1000)
    websocket = ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(
        ReplayRailWebSocket(make_rail(store), fanout=fanout).subscribe(websocket, channel="orders")
    )
    await wait_for_reads(store, 2)

    await websocket.incoming.put({"type": "websocket.disconnect", "code": 1001})
    await asyncio.wait_for(subscription, timeout=1)
    reads_at_disconnect = len(store.read_cursors)
    await asyncio.sleep(0.05)

    assert len(store.read_cursors) == reads_at_disconnect
    assert websocket.closed == []


@pytest.mark.asyncio
@both_modes
async def test_memory_live_reads_with_block_ms_zero_wait_for_events(fanout: bool) -> None:
    # Each read waits until an event arrives. If a read returned at once instead, the
    # reads would spin without yielding until the hook ends the subscription.
    store = ReadHookStore(MemoryEventStore(), reads=50)
    websocket = ScriptedReceiveWebSocket()
    rail = make_rail(store, websocket_read_block_ms=0)
    subscription = asyncio.create_task(
        ReplayRailWebSocket(rail, fanout=fanout).subscribe(websocket, channel="orders")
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
@both_modes
async def test_replay_complete_follows_a_backlog_larger_than_one_batch(fanout: bool) -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(3)]
    store = PublishBeforeRead(inner, reads=2, before={2: [order_created()]})
    websocket = with_control(FakeWebSocket())

    rail = make_rail(store, default_replay_limit=2, websocket_batch_size=2)
    adapter = ReplayRailWebSocket(rail, fanout=fanout)
    await adapter.subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [
        *(f"event:{event.id}" for event in backlog),
        f"replay_complete:{backlog[-1].id}",
        f"event:{store.published[0].id}",
    ]


@pytest.mark.asyncio
@both_modes
async def test_replay_complete_separates_backlog_and_newer_events_in_one_batch(
    fanout: bool,
) -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(2)]
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})
    websocket = with_control(FakeWebSocket())

    rail = make_rail(store, default_replay_limit=1, websocket_batch_size=2)
    adapter = ReplayRailWebSocket(rail, fanout=fanout)
    await adapter.subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [
        f"event:{backlog[0].id}",
        f"event:{backlog[1].id}",
        f"replay_complete:{backlog[1].id}",
        f"event:{store.published[0].id}",
    ]


@pytest.mark.asyncio
@both_modes
async def test_replay_complete_comes_first_on_a_live_start(fanout: bool) -> None:
    inner = MemoryEventStore()
    existing = await inner.publish(order_created())
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})
    websocket = with_control(FakeWebSocket())

    adapter = ReplayRailWebSocket(make_rail(store), fanout=fanout)
    await adapter.subscribe(websocket, channel="orders")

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
@LEGACY_STORE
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
@pytest.mark.parametrize(
    "cursor",
    ["١٢٣-٠", "00-0", "9" * 5000 + "-0", f"{2**64}-0"],
    ids=["non-ASCII digits", "a padded sentinel", "5000 digits", "2**64"],
)
async def test_cursors_outside_the_valid_form_close_with_4400(cursor: str) -> None:
    inner = MemoryEventStore()
    for _ in range(3):
        await inner.publish(order_created(), maxlen=2)
    websocket = FakeWebSocket()

    # A cursor that the store took as valid would go on to wait for live events.
    await asyncio.wait_for(
        ReplayRailWebSocket(make_rail(inner)).subscribe(
            websocket, channel="orders", last_event_id=cursor
        ),
        timeout=5,
    )

    assert websocket.closed == [(4400, "invalid_cursor")]


@pytest.mark.asyncio
async def test_reconnecting_with_an_earlier_cursor_delivers_the_later_events_again() -> None:
    inner = MemoryEventStore()
    first, *later = [await inner.publish(order_created()) for _ in range(3)]
    sessions = []
    # The client received every event but recorded only the first as applied, so it
    # reconnects with that cursor, twice.
    for _ in range(2):
        websocket = FakeWebSocket()
        store = ReadHookStore(inner, reads=0)
        await ReplayRailWebSocket(make_rail(store)).subscribe(
            websocket, channel="orders", last_event_id=first.id
        )
        sessions.append(summary(websocket))

    assert sessions == [event_lines(later), event_lines(later)]


@pytest.mark.asyncio
async def test_a_cursor_outside_the_history_closes_with_4410() -> None:
    inner = MemoryEventStore()
    newest = await inner.publish(order_created())
    ahead = f"{int(newest.id.split('-')[0]) + 3_600_000}-0"
    websocket = with_control(FakeWebSocket())

    await asyncio.wait_for(
        ReplayRailWebSocket(make_rail(inner)).subscribe(
            websocket, channel="orders", last_event_id=ahead
        ),
        timeout=5,
    )

    assert summary(websocket) == ["closing:4410"]
    assert websocket.closed == [(4410, "cursor_outside_history")]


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
@both_modes
async def test_delivered_marks_the_backlog_as_replay_and_newer_events_as_live(
    fanout: bool,
) -> None:
    observer = WebSocketObserver()
    inner = MemoryEventStore()
    await inner.publish(order_created())
    await inner.publish(order_created())
    store = PublishBeforeRead(inner, reads=1, before={1: [order_created()]})

    await ReplayRailWebSocket(make_rail(store, observer), fanout=fanout).subscribe(
        FakeWebSocket(),
        channel="orders",
        last_event_id="0-0",
    )

    assert observer.observations[0] == Subscribed("orders", live=False)
    assert observer.replay_flags() == [True, True, False]


@pytest.mark.asyncio
@LEGACY_STORE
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
@pytest.mark.parametrize(
    ("fanout", "plain_calls", "observed_calls"),
    [
        # Joining the shared loop starts it with one more lookup, observer or not.
        (True, ["replay", "latest_cursor"], ["latest_cursor", "replay", "latest_cursor"]),
        (False, ["replay"], ["latest_cursor", "replay"]),
    ],
    ids=["fanout", "alone"],
)
async def test_an_observer_adds_one_cursor_lookup_to_replay_starts(
    fanout: bool,
    plain_calls: list[str],
    observed_calls: list[str],
) -> None:
    plain = CountingStore()
    observed = CountingStore()

    for store, observer in ((plain, None), (observed, WebSocketObserver())):
        rail = make_rail(ReadHookStore(store, reads=0), observer)
        await ReplayRailWebSocket(rail, fanout=fanout).subscribe(
            FakeWebSocket(),
            channel="orders",
            last_event_id="0-0",
        )

    assert plain.calls == plain_calls
    assert observed.calls == observed_calls


# Fanout: subscriptions to one channel share a read loop (docs/design/fanout.md).


class ConcurrentReads(ReadHookStore):
    """Records the most reads in progress at once, optionally without latest_cursor()."""

    def __init__(self, inner: Any, *, latest_cursor: bool = True) -> None:
        super().__init__(inner, reads=10_000)
        self.has_latest_cursor = latest_cursor
        self.in_flight = 0
        self.most_in_flight = 0

    def __getattr__(self, name: str) -> Any:
        if name == "latest_cursor" and not self.has_latest_cursor:
            raise AttributeError(name)
        return super().__getattr__(name)

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        self.in_flight += 1
        self.most_in_flight = max(self.most_in_flight, self.in_flight)
        try:
            return await super().read(channel, after=after, block_ms=block_ms, limit=limit)
        finally:
            self.in_flight -= 1


class GatedReads(ReadHookStore):
    """Holds each read at ``gate`` while it is closed; with ``fail``, the read then fails."""

    def __init__(self, inner: Any, *, fail: bool = False) -> None:
        super().__init__(inner, reads=10_000)
        self.gate = asyncio.Event()
        self.gate.set()
        self.fail = fail

    async def before_read(self, number: int) -> None:
        del number
        await self.gate.wait()
        if self.fail:
            raise StoreError("read failed", operation="read", channel="orders")


class ReplayHooks(ReadHookStore):
    """Runs hooks before and after given replay calls, counted from 1."""

    def __init__(self, inner: Any) -> None:
        super().__init__(inner, reads=10_000)
        self.replays = 0
        self.before: dict[int, Callable[[], Awaitable[None]]] = {}
        self.after: dict[int, Callable[[], Awaitable[None]]] = {}

    async def replay(self, channel: str, *, after: str | None, limit: int) -> list[ReplayEvent]:
        self.replays += 1
        number = self.replays
        if number in self.before:
            await self.before[number]()
        events: list[ReplayEvent] = await self.inner.replay(channel, after=after, limit=limit)
        if number in self.after:
            await self.after[number]()
        return events


class PhantomTarget(ReadHookStore):
    """Its first latest_cursor() names an event that never arrives; later ones are real."""

    def __init__(self, inner: Any, *, reads: int) -> None:
        super().__init__(inner, reads=reads)
        self.lookups = 0

    async def latest_cursor(self, channel: str) -> str:
        self.lookups += 1
        if self.lookups == 1:
            return "9999999999999-0"
        cursor: str = await self.inner.latest_cursor(channel)
        return cursor


class BlockingSendWebSocket(ScriptedReceiveWebSocket):
    """A client that stopped reading: each send waits until ``release`` is set."""

    def __init__(self) -> None:
        super().__init__()
        self.release = asyncio.Event()

    async def send_json(self, data: Any) -> None:
        await super().send_json(data)
        await self.release.wait()


class HookedAcceptWebSocket(ScriptedReceiveWebSocket):
    """Runs ``on_accept`` while the connection is being accepted."""

    def __init__(self, on_accept: Callable[[], Awaitable[None]]) -> None:
        super().__init__()
        self.on_accept = on_accept

    async def accept(self) -> None:
        await super().accept()
        await self.on_accept()


async def wait_until(condition: Callable[[], bool], what: str) -> None:
    for _ in range(200):
        if condition():
            return
        await asyncio.sleep(0.01)
    raise AssertionError(f"timed out waiting for {what}")


async def disconnect(*websockets: ScriptedReceiveWebSocket) -> None:
    for websocket in websockets:
        await websocket.incoming.put({"type": "websocket.disconnect", "code": 1000})


def event_lines(events: list[ReplayEvent]) -> list[str]:
    return [f"event:{event.id}" for event in events]


@LEGACY_STORE
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("fanout", "latest_cursor", "reads_at_once"),
    [(True, True, 1), (False, True, 2), (True, False, 2)],
    ids=["fanout", "alone", "without-latest-cursor"],
)
async def test_subscribers_of_a_channel_share_one_read_loop(
    fanout: bool,
    latest_cursor: bool,
    reads_at_once: int,
) -> None:
    inner = MemoryEventStore()
    store = ConcurrentReads(inner, latest_cursor=latest_cursor)
    adapter = ReplayRailWebSocket(make_rail(store), fanout=fanout)
    first, second = ScriptedReceiveWebSocket(), ScriptedReceiveWebSocket()
    # A concrete cursor: a live start on a store without latest_cursor() reads after "$",
    # which can miss events published between two reads.
    subscriptions = [
        asyncio.create_task(adapter.subscribe(websocket, channel="orders", last_event_id="0-0"))
        for websocket in (first, second)
    ]
    await wait_for_reads(store, 2)

    published = [await inner.publish(order_created()) for _ in range(3)]
    await wait_until(lambda: len(first.sent) == len(second.sent) == 3, "three events each")
    await disconnect(first, second)
    await asyncio.wait_for(asyncio.gather(*subscriptions), timeout=1)

    assert summary(first) == summary(second) == event_lines(published)
    assert store.most_in_flight == reads_at_once


@pytest.mark.asyncio
async def test_a_reconnecting_subscriber_catches_up_then_follows_the_shared_loop() -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(15)]
    store = ReplayHooks(inner)
    published: list[ReplayEvent] = []

    async def publish() -> None:
        published.append(await inner.publish(order_created()))

    async def publish_and_let_the_loop_read_it() -> None:
        await publish()
        await asyncio.sleep(0.05)

    # Replay 1 is the initial one and comes back full, so replay 2 continues the catch-up.
    store.before[2] = publish
    # Replay 2 comes back short; the loop reads one more event before the join.
    store.after[2] = publish_and_let_the_loop_read_it
    # Replay 3 fills the gap, and also returns an event that the loop queues later.
    store.before[3] = publish
    rail = make_rail(store, default_replay_limit=10, websocket_batch_size=10)
    adapter = ReplayRailWebSocket(rail)
    live, returning = ScriptedReceiveWebSocket(), ScriptedReceiveWebSocket()
    subscriptions = [asyncio.create_task(adapter.subscribe(live, channel="orders"))]
    await wait_for_reads(store, 1)

    subscriptions.append(
        asyncio.create_task(adapter.subscribe(returning, channel="orders", last_event_id="0-0"))
    )
    await wait_until(lambda: len(live.sent) == 3, "the live subscriber to get three events")
    await publish()
    await wait_until(lambda: len(returning.sent) == 19, "the returning subscriber to catch up")
    await disconnect(live, returning)
    await asyncio.wait_for(asyncio.gather(*subscriptions), timeout=1)

    assert summary(returning) == event_lines(backlog + published)
    assert summary(live) == event_lines(published)
    assert store.replays == 3


@pytest.mark.asyncio
async def test_a_large_backlog_does_not_make_a_subscriber_slow() -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(6)]
    store = ReplayHooks(inner)
    published: list[ReplayEvent] = []

    async def publish_while_catching_up() -> None:
        published.extend([await inner.publish(order_created()) for _ in range(3)])
        await asyncio.sleep(0.05)

    # The loop reads three live events while the subscriber is still catching up. Had
    # the subscriber joined first, they would overflow its queue of two.
    store.before[2] = publish_while_catching_up
    rail = make_rail(
        store,
        default_replay_limit=2,
        websocket_batch_size=2,
        websocket_fanout_queue_size=2,
    )
    adapter = ReplayRailWebSocket(rail)
    live, returning = ScriptedReceiveWebSocket(), ScriptedReceiveWebSocket()
    subscriptions = [asyncio.create_task(adapter.subscribe(live, channel="orders"))]
    await wait_for_reads(store, 1)

    subscriptions.append(
        asyncio.create_task(adapter.subscribe(returning, channel="orders", last_event_id="0-0"))
    )
    await wait_until(lambda: len(returning.sent) == 9, "the returning subscriber to catch up")
    published.append(await inner.publish(order_created()))
    await wait_until(lambda: len(returning.sent) == 10, "the next event")
    await disconnect(live, returning)
    await asyncio.wait_for(asyncio.gather(*subscriptions), timeout=1)

    assert summary(returning) == event_lines(backlog + published)
    assert returning.closed == []


async def check_a_trim_during_the_catch_up_closes_with_4410(inner: Any) -> None:
    first = await inner.publish(order_created())
    backlog = [await inner.publish(order_created()) for _ in range(4)]
    store = ReplayHooks(inner)

    async def trim() -> None:
        for _ in range(3):
            await inner.publish(order_created(), maxlen=3, approximate=False)

    # Replay 1, the initial one, comes back full. The trim before replay 2 removes the last
    # event it sent, so the catch-up cannot go on (RR-CUR-02).
    store.before[2] = trim
    rail = make_rail(store, default_replay_limit=2, websocket_batch_size=2)
    websocket = with_control(FakeWebSocket())

    # Without the 4410, the subscription would go on to wait for live events.
    await asyncio.wait_for(
        ReplayRailWebSocket(rail).subscribe(websocket, channel="orders", last_event_id=first.id),
        timeout=5,
    )

    assert summary(websocket) == event_lines(backlog[:2]) + ["closing:4410"]
    assert websocket.closed == [(4410, "replay_window_expired")]
    assert store.replays == 2


@pytest.mark.asyncio
async def test_a_trim_during_the_catch_up_closes_with_4410_with_memory_store() -> None:
    await check_a_trim_during_the_catch_up_closes_with_4410(MemoryEventStore())


@pytest.mark.asyncio
async def test_a_trim_during_the_catch_up_closes_with_4410_with_redis_store(
    redis_event_store: RedisStreamStore,
) -> None:
    await check_a_trim_during_the_catch_up_closes_with_4410(redis_event_store)


@pytest.mark.asyncio
async def test_a_live_start_behind_the_loop_replays_the_gap() -> None:
    inner = MemoryEventStore()
    store = ReadHookStore(inner, reads=10_000)
    adapter = ReplayRailWebSocket(make_rail(store))
    published: list[ReplayEvent] = []

    async def publish_and_let_the_loop_read_it() -> None:
        published.append(await inner.publish(order_created()))
        await asyncio.sleep(0.05)

    first = ScriptedReceiveWebSocket()
    late = HookedAcceptWebSocket(publish_and_let_the_loop_read_it)
    subscriptions = [asyncio.create_task(adapter.subscribe(first, channel="orders"))]
    await wait_for_reads(store, 1)
    subscriptions.append(asyncio.create_task(adapter.subscribe(late, channel="orders")))
    await wait_until(lambda: len(late.sent) == 1, "the gap to be replayed")

    published.append(await inner.publish(order_created()))
    await wait_until(lambda: len(first.sent) == len(late.sent) == 2, "the next event")
    await disconnect(first, late)
    await asyncio.wait_for(asyncio.gather(*subscriptions), timeout=1)

    assert summary(first) == summary(late) == event_lines(published)


@pytest.mark.asyncio
async def test_a_live_start_ahead_of_the_loop_skips_what_it_already_has() -> None:
    inner = MemoryEventStore()
    store = GatedReads(inner)
    adapter = ReplayRailWebSocket(make_rail(store))
    first, late = ScriptedReceiveWebSocket(), ScriptedReceiveWebSocket()
    subscriptions = [asyncio.create_task(adapter.subscribe(first, channel="orders"))]
    await wait_for_reads(store, 1)
    # Hold the loop before its next read, so that it falls behind the next event.
    store.gate.clear()
    await wait_for_reads(store, len(store.read_cursors) + 1)
    before = await inner.publish(order_created())

    subscriptions.append(asyncio.create_task(adapter.subscribe(late, channel="orders")))
    await asyncio.sleep(0.05)
    store.gate.set()
    after = await inner.publish(order_created())
    await wait_until(lambda: len(first.sent) == 2 and len(late.sent) == 1, "the next event")
    await disconnect(first, late)
    await asyncio.wait_for(asyncio.gather(*subscriptions), timeout=1)

    assert summary(first) == event_lines([before, after])
    assert summary(late) == event_lines([after])


@pytest.mark.asyncio
async def test_a_cursor_ahead_of_every_event_closes_without_touching_the_loop() -> None:
    inner = MemoryEventStore()
    store = ReadHookStore(inner, reads=10_000)
    adapter = ReplayRailWebSocket(make_rail(store))
    ahead, live = ScriptedReceiveWebSocket(), ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(adapter.subscribe(live, channel="orders"))
    await wait_for_reads(store, 1)

    # The cursor is outside the history (docs/design/cursor-scope.md), so the subscription
    # closes before it would join the loop.
    await asyncio.wait_for(
        adapter.subscribe(ahead, channel="orders", last_event_id="9999999999999-0"),
        timeout=1,
    )
    event = await inner.publish(order_created())
    await wait_until(lambda: len(live.sent) == 1, "the live subscriber to get the event")
    await disconnect(live)
    await asyncio.wait_for(subscription, timeout=1)

    assert ahead.closed == [(4410, "cursor_outside_history")]
    assert summary(live) == event_lines([event])
    assert "9999999999999-0" not in store.read_cursors


@pytest.mark.asyncio
async def test_a_slow_subscriber_closes_with_4429_without_holding_back_the_others() -> None:
    observer = WebSocketObserver()
    inner = MemoryEventStore()
    store = ReadHookStore(inner, reads=10_000)
    rail = make_rail(store, observer, websocket_batch_size=1, websocket_fanout_queue_size=2)
    adapter = ReplayRailWebSocket(rail)
    fast, slow = ScriptedReceiveWebSocket(), BlockingSendWebSocket()
    fast_subscription = asyncio.create_task(adapter.subscribe(fast, channel="orders"))
    slow_subscription = asyncio.create_task(adapter.subscribe(slow, channel="orders"))
    await wait_for_reads(store, 1)
    await asyncio.sleep(0.05)

    events = [await inner.publish(order_created())]
    await wait_until(lambda: len(slow.sent) == 1, "the slow client to block on an event")
    events += [await inner.publish(order_created()) for _ in range(3)]
    await wait_until(lambda: len(fast.sent) == 4, "the fast client to get every event")
    slow.release.set()
    await asyncio.wait_for(slow_subscription, timeout=1)
    events.append(await inner.publish(order_created()))
    await wait_until(lambda: len(fast.sent) == 5, "the fast client to keep receiving")
    await disconnect(fast)
    await asyncio.wait_for(fast_subscription, timeout=1)

    assert summary(fast) == event_lines(events)
    assert summary(slow) == event_lines(events[:1])
    assert slow.closed == [(4429, "slow_consumer")]
    assert Closed("orders", 4429, "slow_consumer") in observer.observations


@pytest.mark.asyncio
async def test_a_queue_always_has_room_for_one_batch() -> None:
    inner = MemoryEventStore()
    store = GatedReads(inner)
    rail = make_rail(store, websocket_batch_size=3, websocket_fanout_queue_size=1)
    websocket = ScriptedReceiveWebSocket()
    subscription = asyncio.create_task(
        ReplayRailWebSocket(rail).subscribe(websocket, channel="orders")
    )
    await wait_for_reads(store, 1)
    store.gate.clear()
    await wait_for_reads(store, len(store.read_cursors) + 1)
    events = [await inner.publish(order_created()) for _ in range(3)]

    store.gate.set()
    await wait_until(lambda: len(websocket.sent) == 3, "one batch of three events")
    await disconnect(websocket)
    await asyncio.wait_for(subscription, timeout=1)

    assert summary(websocket) == event_lines(events)
    assert websocket.closed == []


@pytest.mark.asyncio
async def test_the_loop_stops_with_its_last_subscriber_and_restarts_with_the_next() -> None:
    inner = MemoryEventStore()
    store = ReadHookStore(inner, reads=10_000)
    adapter = ReplayRailWebSocket(make_rail(store))

    async def subscribe_receive_and_leave() -> None:
        websocket = ScriptedReceiveWebSocket()
        subscription = asyncio.create_task(adapter.subscribe(websocket, channel="orders"))
        await wait_for_reads(store, len(store.read_cursors) + 2)
        event = await inner.publish(order_created())
        await wait_until(lambda: len(websocket.sent) == 1, "the event")
        await disconnect(websocket)
        await asyncio.wait_for(subscription, timeout=1)
        reads_after_leaving = len(store.read_cursors)
        await asyncio.sleep(0.05)

        assert summary(websocket) == event_lines([event])
        assert len(store.read_cursors) == reads_after_leaving

    await subscribe_receive_and_leave()
    # The next subscriber starts a new loop: reads resume, then stop again.
    await subscribe_receive_and_leave()


@pytest.mark.asyncio
async def test_a_failure_of_the_shared_loop_closes_every_subscriber_with_1011() -> None:
    observer = WebSocketObserver()
    store = GatedReads(MemoryEventStore(), fail=True)
    store.gate.clear()
    adapter = ReplayRailWebSocket(make_rail(store, observer))
    websockets = [FakeWebSocket(), FakeWebSocket()]
    subscriptions = [
        asyncio.create_task(adapter.subscribe(websocket, channel="orders"))
        for websocket in websockets
    ]
    await wait_for_reads(store, 1)
    await asyncio.sleep(0.05)

    store.gate.set()
    results = await asyncio.wait_for(
        asyncio.gather(*subscriptions, return_exceptions=True), timeout=1
    )

    assert all(isinstance(result, WebSocketDeliveryError) for result in results)
    assert [close_codes(websocket) for websocket in websockets] == [[1011], [1011]]
    assert observer.kinds().count("Failed") == 1
    assert observer.observations.count(Closed("orders", 1011, "store_error")) == 2


@pytest.mark.asyncio
@both_modes
async def test_replay_complete_when_the_target_never_arrives(fanout: bool) -> None:
    inner = MemoryEventStore()
    backlog = [await inner.publish(order_created()) for _ in range(2)]
    websocket = with_control(FakeWebSocket())

    adapter = ReplayRailWebSocket(make_rail(PhantomTarget(inner, reads=2)), fanout=fanout)
    await adapter.subscribe(websocket, channel="orders", last_event_id="0-0")

    assert summary(websocket) == [*event_lines(backlog), f"replay_complete:{backlog[-1].id}"]


def test_fanout_queue_size_must_be_greater_than_zero() -> None:
    with pytest.raises(ReplayRailError):
        ReplayRailConfig(websocket_fanout_queue_size=0)


# A store with positions of its own (docs/design/cursor-scope.md)


class IntegerCodec:
    """Positions that are plain integers, such as "9" and "10"."""

    def validate(self, channel: str, cursor: str) -> None:
        del channel
        if not (cursor.isascii() and cursor.isdigit()) or cursor != str(int(cursor)):
            raise InvalidCursorError("cursor must be a plain integer")

    def compare(self, channel: str, left: str, right: str) -> int:
        del channel
        return (int(left) > int(right)) - (int(left) < int(right))


class IntegerStore:
    """Numbers its events 1, 2, 3... A core that parsed <milliseconds>-<sequence> would
    reject these cursors, and one that compared them as text would put "10" before "9"."""

    cursor_codec = IntegerCodec()

    def __init__(self) -> None:
        self.events: list[ReplayEvent] = []
        self.published = asyncio.Condition()

    async def publish(
        self,
        event: NewEvent,
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> ReplayEvent:
        del maxlen, approximate
        stored = ReplayEvent(
            id=str(len(self.events) + 1),
            channel=event.channel,
            type=event.type,
            payload=event.payload,
            actor=event.actor,
            metadata=event.metadata,
            created_at=event.created_at,
            event_id=event.event_id,
        )
        self.events.append(stored)
        async with self.published:
            self.published.notify_all()
        return stored

    def _after(self, after: str | None, limit: int) -> list[ReplayEvent]:
        start = 0 if after in (None, "0-0") else int(after)
        return [event for event in self.events if int(event.id) > start][:limit]

    async def replay(self, channel: str, *, after: str | None, limit: int) -> list[ReplayEvent]:
        del channel
        return [] if after == "$" else self._after(after, limit)

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        del channel
        events = self._after(after, limit)
        if events or block_ms is None:
            return events
        async with self.published:
            try:
                await asyncio.wait_for(self.published.wait(), timeout=block_ms / 1000 or None)
            except TimeoutError:
                return []
        return self._after(after, limit)

    async def latest_cursor(self, channel: str) -> str:
        del channel
        return self.events[-1].id if self.events else "0-0"

    async def close(self) -> None:
        return None


@pytest.mark.asyncio
@both_modes
async def test_a_store_with_integer_positions_works_through_the_adapter(fanout: bool) -> None:
    store = IntegerStore()
    for _ in range(9):
        await store.publish(order_created())
    observer = WebSocketObserver()
    rail = make_rail(store, observer=observer, default_replay_limit=2, websocket_batch_size=2)
    adapter = ReplayRailWebSocket(rail, fanout=fanout)
    websocket = with_control(ScriptedReceiveWebSocket())

    subscription = asyncio.create_task(
        adapter.subscribe(websocket, channel="orders", last_event_id="7")
    )
    await wait_until(lambda: len(websocket.sent) == 3, "the backlog and replay_complete")
    # Live events past "9", where positions compared as text would come out wrong.
    for _ in range(2):
        await store.publish(order_created())
    await wait_until(lambda: len(websocket.sent) == 5, "the live events")
    await disconnect(websocket)
    await asyncio.wait_for(subscription, timeout=1)

    assert summary(websocket) == [
        "event:8",
        "event:9",
        "replay_complete:9",
        "event:10",
        "event:11",
    ]
    assert observer.replay_flags() == [True, True, False, False]
