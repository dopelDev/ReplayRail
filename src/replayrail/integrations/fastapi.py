from __future__ import annotations

import asyncio
import inspect
from collections import deque
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from replayrail.cursors import ChannelCursors
from replayrail.errors import (
    CursorOutsideHistoryError,
    InvalidChannelError,
    InvalidCursorError,
    ReplayWindowExpiredError,
    StoreError,
    WebSocketDeliveryError,
)
from replayrail.events import (
    ReplayEvent,
    replay_event_to_dict,
    validate_channel,
)
from replayrail.observer import Closed, Delivered, Subscribed, Unsubscribed, notify
from replayrail.rail import ReplayRail

# Close code for an invalid channel or cursor: the client should fix the request
# instead of retrying it unchanged.
CLOSE_INVALID_REQUEST = 4400
# Close code for a subscription the authorize hook denied: the client should not retry
# with the same credentials.
CLOSE_FORBIDDEN = 4403
# Close code for a cursor older than retained history, or outside the channel's current
# history: the client should resynchronize.
CLOSE_REPLAY_WINDOW_EXPIRED = 4410
# Close code for a subscriber that fell too far behind its channel's shared read loop:
# the client should reconnect with its last cursor.
CLOSE_SLOW_CONSUMER = 4429
# Close code for a store failure or another server error: the client may retry with
# its last cursor.
CLOSE_INTERNAL_ERROR = 1011


class WebSocketLike(Protocol):
    query_params: Mapping[str, str]

    async def accept(self) -> None: ...

    async def send_json(self, data: Any) -> None: ...

    async def close(self, code: int = 1000, reason: str | None = None) -> None: ...


# authorize(websocket, channel) returns whether the client may subscribe to the channel,
# directly or as an awaitable. The WebSocket is typed Any so that a hook written for
# Starlette's or FastAPI's WebSocket class type-checks as is.
Authorize = Callable[[Any, str], bool | Awaitable[bool]]


class ReplayRailWebSocket:
    """Deliver a ReplayRail channel over WebSockets.

    ``authorize`` is an optional hook called as ``authorize(websocket, channel)`` for every
    subscription, before the connection is accepted and after the channel is validated. A
    false result closes the connection with 4403 (``CLOSE_FORBIDDEN``); an exception closes
    it with 1011 and raises WebSocketDeliveryError.

    With ``fanout`` (the default), the subscriptions to a channel share one read loop per
    adapter, so create the adapter once. A subscriber that falls more than
    ``websocket_fanout_queue_size`` events behind that loop closes with 4429
    (``CLOSE_SLOW_CONSUMER``). ``fanout=False``, or a store without ``latest_cursor()``,
    keeps one read loop per subscription. See docs/design/fanout.md.

    The rail's observer, if any, receives ``subscribed``, ``delivered``, ``closed`` and
    ``unsubscribed``. See docs/design/observability.md.
    """

    def __init__(
        self,
        rail: ReplayRail,
        *,
        authorize: Authorize | None = None,
        fanout: bool = True,
    ) -> None:
        self._rail = rail
        self._authorize = authorize
        self._fanout = fanout
        self._loops: dict[str, _ChannelLoop] = {}

    async def subscribe(
        self,
        websocket: WebSocketLike,
        *,
        channel: str,
        last_event_id: str | None = None,
        auto_accept: bool = True,
        control_messages: bool | None = None,
    ) -> None:
        """Send replayed and live events for ``channel`` until the client disconnects.

        A live start (no ``last_event_id`` with ``default_start_position="latest"``, or
        ``last_event_id="$"``) is looked up before the connection is accepted, so every
        event published once the client sees the connection open is delivered.

        Client errors close the connection and return: an invalid channel or cursor closes
        with 4400, a cursor older than retained history or outside the channel's current
        history closes with 4410, and a subscriber that falls too far behind its channel's
        shared read loop closes with 4429. Store failures and other server errors close
        with 1011 and raise WebSocketDeliveryError, so the server can log them. The
        connection is accepted before it is closed, so the client always receives the
        code.

        Control messages are sent when ``control_messages`` is true or, when it is None,
        when the client connects with the query parameter ``control=1``. The client then
        also receives ``{"control": "replay_complete", "cursor": ...}`` once it has caught
        up with the history that existed when it connected, and ``{"control": "closing",
        "code": ..., "reason": ...}`` before a close. See docs/design/websocket-protocol.md.

        If the WebSocket has ``receive()``, as Starlette and FastAPI WebSockets do, it is
        watched for the client's disconnect, so delivery stops as soon as the client goes
        away, even on an idle channel. Messages from the client are ignored.
        """
        explicit_cursor = last_event_id or websocket.query_params.get("last_event_id")
        controls = (
            control_messages
            if control_messages is not None
            else websocket.query_params.get("control") == "1"
        )
        observer = self._rail.observer
        accepted = not auto_accept
        subscribed = False

        async def close(code: int, reason: str) -> None:
            await _close(websocket, code, reason, accept=not accepted, announce=controls)
            if observer is not None:
                notify(observer.closed, Closed(channel, code, reason))

        try:
            start = await self._resolve_start(websocket, channel, explicit_cursor, controls)
            if not accepted:
                if not await _accept(websocket):
                    return
                accepted = True
            if observer is not None:
                live = start.live_cursor is not None
                notify(observer.subscribed, Subscribed(channel, live))
            subscribed = True
            await self._deliver_until_disconnect(websocket, start)
        except _ForbiddenError:
            await close(CLOSE_FORBIDDEN, "forbidden")
        except _SlowConsumerError:
            await close(CLOSE_SLOW_CONSUMER, "slow_consumer")
        except InvalidChannelError:
            await close(CLOSE_INVALID_REQUEST, "invalid_channel")
        except InvalidCursorError:
            await close(CLOSE_INVALID_REQUEST, "invalid_cursor")
        except CursorOutsideHistoryError:
            await close(CLOSE_REPLAY_WINDOW_EXPIRED, "cursor_outside_history")
        except ReplayWindowExpiredError:
            await close(CLOSE_REPLAY_WINDOW_EXPIRED, "replay_window_expired")
        except Exception as exc:
            if _is_disconnect_error(exc):
                return
            if isinstance(exc, WebSocketDeliveryError):
                # Accepting failed, so there is no open connection to close.
                raise
            await close(
                CLOSE_INTERNAL_ERROR,
                "store_error" if isinstance(exc, StoreError) else "internal_error",
            )
            raise WebSocketDeliveryError(f"websocket delivery failed: {exc}") from exc
        finally:
            if subscribed and observer is not None:
                notify(observer.unsubscribed, Unsubscribed(channel))

    async def _resolve_start(
        self,
        websocket: WebSocketLike,
        channel: str,
        last_event_id: str | None,
        control_messages: bool,
    ) -> _Start:
        """Work out where the subscription starts. Runs before the connection is accepted.

        The order is fixed: validate the channel, authorize, then look up the cursor, so a
        denied client never causes a store lookup.
        """
        validate_channel(channel)
        cursors = self._rail.channel_cursors(channel)
        authorize = self._authorize
        if authorize is not None and not await _authorized(authorize, websocket, channel):
            raise _ForbiddenError
        if last_event_id == "$" or (
            not last_event_id and self._rail.config.default_start_position == "latest"
        ):
            # Redis documents "$" for the first XREAD only, so resolve it once to a
            # concrete ID that every later read continues from.
            live_cursor = await self._rail.latest_cursor(channel)
            return _Start(channel, last_event_id, live_cursor, control_messages, None, cursors)

        target = None
        if control_messages or self._rail.observer is not None:
            # The newest ID separates the history the client missed from newer events,
            # for replay_complete and for the replay flag of delivered observations.
            newest = await self._rail.latest_cursor(channel)
            target = None if newest == "$" else newest
        return _Start(channel, last_event_id, None, control_messages, target, cursors)

    async def _deliver_until_disconnect(self, websocket: WebSocketLike, start: _Start) -> None:
        receive = getattr(websocket, "receive", None)
        if receive is None:
            # Without receive(), a disconnect is only noticed when a send fails.
            await self._deliver(websocket, start)
            return

        delivery = asyncio.ensure_future(self._deliver(websocket, start))
        disconnect = asyncio.ensure_future(_wait_for_disconnect(receive))
        try:
            await asyncio.wait((delivery, disconnect), return_when=asyncio.FIRST_COMPLETED)
        finally:
            disconnect.cancel()
            delivery.cancel()
            await asyncio.wait((delivery, disconnect))
        if not delivery.cancelled():
            # Delivery ended first, so it raised: let subscribe() map the error.
            delivery.result()

    async def _deliver(self, websocket: WebSocketLike, start: _Start) -> None:
        completion: _ReplayCompletion | None = None
        caught_up = True
        if start.live_cursor is not None:
            cursor = start.live_cursor
            if start.control_messages:
                # A live start has no history to catch up with.
                await _ReplayCompletion(None, start.cursors).send(
                    websocket, None if cursor == "$" else cursor
                )
        else:
            if start.control_messages:
                completion = _ReplayCompletion(start.target, start.cursors)
            cursor, caught_up = await self._send_initial_events(websocket, start, completion)
            if completion is not None and completion.target is None:
                # Without a target, the end of the initial replay is the best estimate.
                await completion.send(websocket, cursor)

        if self._shares_reads():
            await self._follow_channel(websocket, start, cursor, completion, caught_up=caught_up)
        else:
            await self._read_alone(websocket, start, cursor, completion)

    def _shares_reads(self) -> bool:
        # A shared loop starts at the newest event ID, which needs latest_cursor().
        return self._fanout and getattr(self._rail.store, "latest_cursor", None) is not None

    async def _read_alone(
        self,
        websocket: WebSocketLike,
        start: _Start,
        cursor: str,
        completion: _ReplayCompletion | None,
    ) -> None:
        """Read the channel for this subscription only, as without fanout."""
        while True:
            events = await self._rail.read(
                start.channel,
                after=cursor,
                block_ms=self._rail.config.websocket_read_block_ms,
                limit=self._rail.config.websocket_batch_size,
            )
            if completion is not None and not events:
                # Nothing is left to read, so the client has caught up.
                await completion.send(websocket, cursor)
            cursor = await self._send_events(
                websocket,
                start,
                events,
                fallback_cursor=cursor,
                completion=completion,
                initial=False,
            )

    async def _follow_channel(
        self,
        websocket: WebSocketLike,
        start: _Start,
        cursor: str,
        completion: _ReplayCompletion | None,
        *,
        caught_up: bool,
    ) -> None:
        """Deliver live events through the channel's shared read loop.

        The steps follow docs/design/fanout.md: catch up alone, join the loop, replay what
        it read before the join, then follow it.
        """
        batch_size = self._rail.config.websocket_batch_size
        while not caught_up:
            events = await self._rail.replay(start.channel, after=cursor, limit=batch_size)
            cursor = await self._send_events(
                websocket,
                start,
                events,
                fallback_cursor=cursor,
                completion=completion,
                initial=False,
            )
            caught_up = len(events) < batch_size
        if completion is not None:
            # The short replay that ended the catch-up stands in for the empty read that
            # sends replay_complete without fanout.
            await completion.send(websocket, cursor)

        loop, subscriber, position = await self._join(start.channel)
        try:
            while start.cursors.lt(cursor, position):
                events = await self._rail.replay(start.channel, after=cursor, limit=batch_size)
                if not events:
                    break
                cursor = await self._send_events(
                    websocket,
                    start,
                    events,
                    fallback_cursor=cursor,
                    completion=completion,
                    initial=False,
                    subscriber=subscriber,
                )
            while True:
                queued = await subscriber.next_batch()
                # Skip the events that the replays above already sent.
                events = [event for event in queued if start.cursors.gt(event.id, cursor)]
                cursor = await self._send_events(
                    websocket,
                    start,
                    events,
                    fallback_cursor=cursor,
                    completion=completion,
                    initial=False,
                    subscriber=subscriber,
                )
        finally:
            await loop.leave(subscriber)

    async def _join(self, channel: str) -> tuple[_ChannelLoop, _Subscriber, str]:
        """Join the channel's loop, or start one at the newest event.

        Returns the loop, the subscriber's queue, and the loop's position at the join.
        """
        loop = self._loops.get(channel)
        if loop is None:
            newest = await self._rail.latest_cursor(channel)
            # Another subscriber may have started a loop during the lookup.
            loop = self._loops.get(channel)
            if loop is None:
                loop = _ChannelLoop(self._rail, channel, newest, on_stop=self._forget)
                self._loops[channel] = loop
        config = self._rail.config
        # The loop delivers a whole batch at once, so a queue always has room for one.
        queue_size = max(config.websocket_fanout_queue_size, config.websocket_batch_size)
        subscriber, position = loop.join(queue_size)
        return loop, subscriber, position

    def _forget(self, loop: _ChannelLoop) -> None:
        if self._loops.get(loop.channel) is loop:
            del self._loops[loop.channel]

    async def _send_initial_events(
        self,
        websocket: WebSocketLike,
        start: _Start,
        completion: _ReplayCompletion | None,
    ) -> tuple[str, bool]:
        """Send the first replay. Returns the cursor, and whether the replay was short."""
        limit = self._rail.config.default_replay_limit
        if start.last_event_id:
            after: str | None = start.last_event_id
            fallback_cursor = start.last_event_id
        else:
            after = None
            fallback_cursor = "0-0"
        events = await self._rail.replay(start.channel, after=after, limit=limit)
        cursor = await self._send_events(
            websocket,
            start,
            events,
            fallback_cursor=fallback_cursor,
            completion=completion,
            initial=True,
        )
        return cursor, len(events) < limit

    async def _send_events(
        self,
        websocket: WebSocketLike,
        start: _Start,
        events: list[ReplayEvent],
        *,
        fallback_cursor: str,
        completion: _ReplayCompletion | None,
        initial: bool,
        subscriber: _Subscriber | None = None,
    ) -> str:
        observer = self._rail.observer
        cursor = fallback_cursor
        for event in events:
            if subscriber is not None and subscriber.slow:
                raise _SlowConsumerError
            if completion is not None and completion.due_before(event.id):
                await completion.send(websocket, cursor)
            await websocket.send_json(event_to_dict(event))
            cursor = event.id
            if observer is not None:
                notify(observer.delivered, _delivered(start, event, initial=initial))
        if completion is not None and completion.reached(cursor):
            await completion.send(websocket, cursor)
        return cursor


class _ForbiddenError(Exception):
    """The authorize hook denied the subscription."""


class _SlowConsumerError(Exception):
    """The subscriber's queue had no room for a batch from its channel's shared loop."""


@dataclass(slots=True)
class _Start:
    """Where a subscription starts, resolved before the connection is accepted."""

    channel: str
    last_event_id: str | None
    # The cursor a live start reads after, or None for a start with a replay.
    live_cursor: str | None
    control_messages: bool
    # For a replay start with control messages or an observer: the newest event ID when
    # the subscription started, or None when the store cannot tell.
    target: str | None
    # Compares the channel's positions with the store's cursor codec.
    cursors: ChannelCursors

    def is_replay(self, event_id: str, *, initial: bool) -> bool:
        """Whether an event belongs to the history the client missed while away."""
        if self.live_cursor is not None:
            return False
        if self.target is None:
            # Without a target, the initial replay is the best estimate of the history.
            return initial
        return not self.cursors.gt(event_id, self.target)


class _ReplayCompletion:
    """Send replay_complete once, where docs/design/websocket-protocol.md places it."""

    def __init__(self, target: str | None, cursors: ChannelCursors) -> None:
        self.target = target
        self.cursors = cursors
        self.sent = False

    def due_before(self, event_id: str) -> bool:
        """True if ``event_id`` is the first event published after the subscription began."""
        return not self.sent and self.target is not None and self.cursors.gt(event_id, self.target)

    def reached(self, cursor: str) -> bool:
        """True if the client has received every event up to the target."""
        return (
            not self.sent and self.target is not None and not self.cursors.lt(cursor, self.target)
        )

    async def send(self, websocket: WebSocketLike, cursor: str | None) -> None:
        if self.sent:
            return
        self.sent = True
        await websocket.send_json({"control": "replay_complete", "cursor": cursor})


class _ChannelLoop:
    """The read loop that one channel's subscribers share. See docs/design/fanout.md."""

    def __init__(
        self,
        rail: ReplayRail,
        channel: str,
        position: str,
        *,
        on_stop: Callable[[_ChannelLoop], None],
    ) -> None:
        self._rail = rail
        self.channel = channel
        # The ID of the last event read, or the newest event when the loop started.
        self.position = position
        self._subscribers: set[_Subscriber] = set()
        self._on_stop = on_stop
        self._task: asyncio.Future[None] | None = None
        self._stopped = False

    def join(self, queue_size: int) -> tuple[_Subscriber, str]:
        """Add a subscriber, and return it with the position it joins at."""
        subscriber = _Subscriber(queue_size)
        self._subscribers.add(subscriber)
        if self._task is None:
            self._task = asyncio.ensure_future(self._run())
        return subscriber, self.position

    async def leave(self, subscriber: _Subscriber) -> None:
        """Remove a subscriber. The last one to leave stops the loop."""
        self._subscribers.discard(subscriber)
        if self._subscribers:
            return
        self._stop()
        task = self._task
        if task is None:
            return
        if not task.done():
            task.cancel()
            await asyncio.wait((task,))
        if not task.cancelled():
            # Retrieve the failure that ended the loop, which every subscriber has already
            # received, so that asyncio does not report it as unhandled.
            task.exception()

    def _stop(self) -> None:
        # From now on, the next subscriber of the channel starts a new loop.
        if not self._stopped:
            self._stopped = True
            self._on_stop(self)

    async def _run(self) -> None:
        config = self._rail.config
        try:
            while self._subscribers:
                events = await self._rail.read(
                    self.channel,
                    after=self.position,
                    block_ms=config.websocket_read_block_ms,
                    limit=config.websocket_batch_size,
                )
                if not events:
                    continue
                # Queueing the batch and moving the position happen in one step, so a
                # subscriber that joins later gets exactly the events after the position.
                for subscriber in list(self._subscribers):
                    if not subscriber.offer(events):
                        self._subscribers.discard(subscriber)
                self.position = events[-1].id
                # Let the subscribers take the batch before the next read, which returns
                # at once when more events are waiting.
                await asyncio.sleep(0)
        except Exception as exc:
            # Every subscriber closes as it would if its own read had failed. The rail
            # has already reported the failure once.
            for subscriber in self._subscribers:
                subscriber.fail(exc)
            self._subscribers.clear()
            raise
        finally:
            self._stop()


class _Subscriber:
    """A subscription's queue of events from its channel's shared loop."""

    def __init__(self, queue_size: int) -> None:
        self._queue_size = queue_size
        self._events: deque[ReplayEvent] = deque()
        self._error: Exception | None = None
        self._ready = asyncio.Event()
        # Set by the loop when the queue had no room for a batch.
        self.slow = False

    def offer(self, events: list[ReplayEvent]) -> bool:
        """Queue a batch, or mark the subscriber slow if it does not fit."""
        if len(self._events) + len(events) > self._queue_size:
            self.slow = True
            self._events.clear()
        else:
            self._events.extend(events)
        self._ready.set()
        return not self.slow

    def fail(self, error: Exception) -> None:
        self._error = error
        self._ready.set()

    async def next_batch(self) -> list[ReplayEvent]:
        """Return every queued event, waiting while there is none."""
        while True:
            if self.slow:
                raise _SlowConsumerError
            if self._events:
                batch = list(self._events)
                self._events.clear()
                return batch
            if self._error is not None:
                raise self._error
            self._ready.clear()
            await self._ready.wait()


def event_to_dict(event: ReplayEvent) -> dict[str, Any]:
    return replay_event_to_dict(event)


def _delivered(start: _Start, event: ReplayEvent, *, initial: bool) -> Delivered:
    latency_seconds = (datetime.now(UTC) - event.created_at).total_seconds()
    replay = start.is_replay(event.id, initial=initial)
    return Delivered(start.channel, event, latency_seconds, replay)


async def _wait_for_disconnect(receive: Callable[[], Awaitable[Any]]) -> None:
    """Return once the client disconnects. Messages from the client are ignored.

    An error from receive() also ends the wait, because the connection is no longer
    usable.
    """
    with suppress(Exception):
        while True:
            message = await receive()
            if isinstance(message, Mapping) and message.get("type") == "websocket.disconnect":
                return


async def _authorized(authorize: Authorize, websocket: WebSocketLike, channel: str) -> bool:
    allowed = authorize(websocket, channel)
    if inspect.isawaitable(allowed):
        return bool(await allowed)
    return bool(allowed)


async def _accept(websocket: WebSocketLike) -> bool:
    """Accept the connection, or return False if the client disconnected meanwhile."""
    try:
        await websocket.accept()
    except Exception as exc:
        if _is_disconnect_error(exc):
            return False
        raise WebSocketDeliveryError(f"websocket accept failed: {exc}") from exc
    return True


async def _close(
    websocket: WebSocketLike,
    code: int,
    reason: str,
    *,
    accept: bool,
    announce: bool,
) -> None:
    # A connection that is not accepted yet is accepted first, so the client receives the
    # code instead of a failed handshake. With ``announce``, a closing control message
    # repeats the code and reason first. The client may already be gone, so all of this is
    # best effort.
    with suppress(Exception):
        if accept:
            await websocket.accept()
        if announce:
            with suppress(Exception):
                await websocket.send_json({"control": "closing", "code": code, "reason": reason})
        await websocket.close(code=code, reason=reason)


def _is_disconnect_error(exc: BaseException) -> bool:
    return exc.__class__.__name__ in {"WebSocketDisconnect", "ClientDisconnect"}
