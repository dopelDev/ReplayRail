from __future__ import annotations

import asyncio
import inspect
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from replayrail.errors import (
    InvalidChannelError,
    InvalidCursorError,
    ReplayWindowExpiredError,
    StoreError,
    WebSocketDeliveryError,
)
from replayrail.events import (
    ReplayEvent,
    replay_event_to_dict,
    stream_id_gt,
    stream_id_lt,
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
# Close code for a cursor older than retained history: the client should reload its
# state and reconnect without a cursor.
CLOSE_REPLAY_WINDOW_EXPIRED = 4410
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

    The rail's observer, if any, receives ``subscribed``, ``delivered``, ``closed`` and
    ``unsubscribed``. See docs/design/observability.md.
    """

    def __init__(self, rail: ReplayRail, *, authorize: Authorize | None = None) -> None:
        self._rail = rail
        self._authorize = authorize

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
        with 4400, and a cursor older than retained history closes with 4410. Store failures
        and other server errors close with 1011 and raise WebSocketDeliveryError, so the
        server can log them. The connection is accepted before it is closed, so the client
        always receives the code.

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
        except InvalidChannelError:
            await close(CLOSE_INVALID_REQUEST, "invalid_channel")
        except InvalidCursorError:
            await close(CLOSE_INVALID_REQUEST, "invalid_cursor")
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
        authorize = self._authorize
        if authorize is not None and not await _authorized(authorize, websocket, channel):
            raise _ForbiddenError
        if last_event_id == "$" or (
            not last_event_id and self._rail.config.default_start_position == "latest"
        ):
            # Redis documents "$" for the first XREAD only, so resolve it once to a
            # concrete ID that every later read continues from.
            live_cursor = await self._rail.latest_cursor(channel)
            return _Start(channel, last_event_id, live_cursor, control_messages, target=None)

        target = None
        if control_messages or self._rail.observer is not None:
            # The newest ID separates the history the client missed from newer events,
            # for replay_complete and for the replay flag of delivered observations.
            newest = await self._rail.latest_cursor(channel)
            target = None if newest == "$" else newest
        return _Start(channel, last_event_id, None, control_messages, target)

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
        if start.live_cursor is not None:
            cursor = start.live_cursor
            if start.control_messages:
                # A live start has no history to catch up with.
                await _ReplayCompletion(None).send(websocket, None if cursor == "$" else cursor)
        else:
            if start.control_messages:
                completion = _ReplayCompletion(start.target)
            cursor = await self._send_initial_events(websocket, start, completion)
            if completion is not None and completion.target is None:
                # Without a target, the end of the initial replay is the best estimate.
                await completion.send(websocket, cursor)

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

    async def _send_initial_events(
        self,
        websocket: WebSocketLike,
        start: _Start,
        completion: _ReplayCompletion | None,
    ) -> str:
        if start.last_event_id:
            events = await self._rail.replay(start.channel, after=start.last_event_id)
            fallback_cursor = start.last_event_id
        else:
            events = await self._rail.replay(start.channel, after=None)
            fallback_cursor = "0-0"
        return await self._send_events(
            websocket,
            start,
            events,
            fallback_cursor=fallback_cursor,
            completion=completion,
            initial=True,
        )

    async def _send_events(
        self,
        websocket: WebSocketLike,
        start: _Start,
        events: list[ReplayEvent],
        *,
        fallback_cursor: str,
        completion: _ReplayCompletion | None,
        initial: bool,
    ) -> str:
        observer = self._rail.observer
        cursor = fallback_cursor
        for event in events:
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

    def is_replay(self, event_id: str, *, initial: bool) -> bool:
        """Whether an event belongs to the history the client missed while away."""
        if self.live_cursor is not None:
            return False
        if self.target is None:
            # Without a target, the initial replay is the best estimate of the history.
            return initial
        return not stream_id_gt(event_id, self.target)


class _ReplayCompletion:
    """Send replay_complete once, where docs/design/websocket-protocol.md places it."""

    def __init__(self, target: str | None) -> None:
        self.target = target
        self.sent = False

    def due_before(self, event_id: str) -> bool:
        """True if ``event_id`` is the first event published after the subscription began."""
        return not self.sent and self.target is not None and stream_id_gt(event_id, self.target)

    def reached(self, cursor: str) -> bool:
        """True if the client has received every event up to the target."""
        return not self.sent and self.target is not None and not stream_id_lt(cursor, self.target)

    async def send(self, websocket: WebSocketLike, cursor: str | None) -> None:
        if self.sent:
            return
        self.sent = True
        await websocket.send_json({"control": "replay_complete", "cursor": cursor})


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
