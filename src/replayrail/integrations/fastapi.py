from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from contextlib import suppress
from typing import Any, Protocol

from replayrail.errors import (
    InvalidChannelError,
    InvalidCursorError,
    ReplayWindowExpiredError,
    StoreError,
    WebSocketDeliveryError,
)
from replayrail.events import ReplayEvent, replay_event_to_dict, validate_channel
from replayrail.rail import ReplayRail

# Close code for an invalid channel or cursor: the client should fix the request
# instead of retrying it unchanged.
CLOSE_INVALID_REQUEST = 4400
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


class ReplayRailWebSocket:
    def __init__(self, rail: ReplayRail) -> None:
        self._rail = rail

    async def subscribe(
        self,
        websocket: WebSocketLike,
        *,
        channel: str,
        last_event_id: str | None = None,
        auto_accept: bool = True,
    ) -> None:
        """Send replayed and live events for ``channel`` until the client disconnects.

        Client errors close the connection and return: an invalid channel or cursor closes
        with 4400, and a cursor older than retained history closes with 4410. Store failures
        and other server errors close with 1011 and raise WebSocketDeliveryError, so the
        server can log them.

        If the WebSocket has ``receive()``, as Starlette and FastAPI WebSockets do, it is
        watched for the client's disconnect, so delivery stops as soon as the client goes
        away, even on an idle channel. Messages from the client are ignored.
        """
        try:
            if auto_accept:
                await websocket.accept()
        except Exception as exc:
            if _is_disconnect_error(exc):
                return
            raise WebSocketDeliveryError(f"websocket accept failed: {exc}") from exc

        try:
            await self._deliver_until_disconnect(websocket, channel, last_event_id)
        except InvalidChannelError:
            await _close(websocket, CLOSE_INVALID_REQUEST, "invalid_channel")
        except InvalidCursorError:
            await _close(websocket, CLOSE_INVALID_REQUEST, "invalid_cursor")
        except ReplayWindowExpiredError:
            await _close(websocket, CLOSE_REPLAY_WINDOW_EXPIRED, "replay_window_expired")
        except Exception as exc:
            if _is_disconnect_error(exc):
                return
            reason = "store_error" if isinstance(exc, StoreError) else "internal_error"
            await _close(websocket, CLOSE_INTERNAL_ERROR, reason)
            raise WebSocketDeliveryError(f"websocket delivery failed: {exc}") from exc

    async def _deliver_until_disconnect(
        self,
        websocket: WebSocketLike,
        channel: str,
        last_event_id: str | None,
    ) -> None:
        receive = getattr(websocket, "receive", None)
        if receive is None:
            # Without receive(), a disconnect is only noticed when a send fails.
            await self._deliver(websocket, channel, last_event_id)
            return

        delivery = asyncio.ensure_future(self._deliver(websocket, channel, last_event_id))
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

    async def _deliver(
        self,
        websocket: WebSocketLike,
        channel: str,
        last_event_id: str | None,
    ) -> None:
        validate_channel(channel)
        explicit_cursor = last_event_id or websocket.query_params.get("last_event_id")
        cursor = await self._send_initial_events(websocket, channel, explicit_cursor)

        while True:
            events = await self._rail.read(
                channel,
                after=cursor,
                block_ms=self._rail.config.websocket_read_block_ms,
                limit=self._rail.config.websocket_batch_size,
            )
            cursor = await self._send_events(websocket, events, fallback_cursor=cursor)

    async def _send_initial_events(
        self,
        websocket: WebSocketLike,
        channel: str,
        last_event_id: str | None,
    ) -> str:
        if last_event_id == "$" or (
            not last_event_id and self._rail.config.default_start_position == "latest"
        ):
            # Redis documents "$" for the first XREAD only. Resolving it once to a
            # concrete ID keeps events published between two live reads from being skipped.
            return await self._rail.latest_cursor(channel)

        if last_event_id:
            events = await self._rail.replay(channel, after=last_event_id)
            return await self._send_events(websocket, events, fallback_cursor=last_event_id)

        events = await self._rail.replay(channel, after=None)
        return await self._send_events(websocket, events, fallback_cursor="0-0")

    async def _send_events(
        self,
        websocket: WebSocketLike,
        events: list[ReplayEvent],
        *,
        fallback_cursor: str,
    ) -> str:
        cursor = fallback_cursor
        for event in events:
            await websocket.send_json(event_to_dict(event))
            cursor = event.id
        return cursor


def event_to_dict(event: ReplayEvent) -> dict[str, Any]:
    return replay_event_to_dict(event)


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


async def _close(websocket: WebSocketLike, code: int, reason: str) -> None:
    # The client may already be gone, so closing is best effort.
    with suppress(Exception):
        await websocket.close(code=code, reason=reason)


def _is_disconnect_error(exc: BaseException) -> bool:
    return exc.__class__.__name__ in {"WebSocketDisconnect", "ClientDisconnect"}
