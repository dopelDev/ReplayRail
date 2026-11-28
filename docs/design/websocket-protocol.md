# Design: WebSocket Protocol

Status: approved on 2026-11-28. Control messages are implemented in 0.2.21; the authorization hook is not implemented yet. This is step 1 of `ROADMAP.md`.

## Goals

- Tell a client when it has caught up with the history that existed when it connected.
- Explain a close in the data channel as well as in the close frame.
- Let the application decide, per channel, whether a client may subscribe.
- Change nothing for current clients and applications unless they opt in.

## Control Messages

### Format

Events keep their current shape. A control message is a JSON object with a `control` key, which no event has:

```json
{"control": "replay_complete", "cursor": "1719367320123-0"}
```

A client tells them apart with one check: if the object has `control`, it is a control message; otherwise it is an event.

### Opt-in

Control messages are sent only when the subscription enables them:

- `subscribe(..., control_messages=None)` is the default. In that case a client enables them by connecting with the query parameter `control=1`; any other value, or no value, disables them.
- `subscribe(..., control_messages=True)` or `False` lets the application force the choice, as `last_event_id` already can.

Clients that do not ask for control messages receive exactly what they receive today.

### `replay_complete`

```json
{"control": "replay_complete", "cursor": "<stream ID or null>"}
```

- It is sent once per subscription. It comes after every event that was in the stream when the subscription started and before any event published later.
- Before accepting the connection, the subscription looks up the newest event ID with `ReplayRail.latest_cursor()`. That ID is the catch-up target `T`. A live start already resolves it; a replay start resolves it only when control messages are enabled.
- Live start (no `last_event_id` with `default_start_position="latest"`, or `last_event_id=$`): there is nothing to catch up, so the message is sent right after accepting, with `cursor` set to `T`.
- Replay start (`last_event_id`, or `default_start_position="earliest"`): events are sent as today. The message is inserted before the first event whose ID is greater than `T`. It is also sent when the delivered cursor reaches `T`, or when a read comes back empty. Its `cursor` is the last event ID sent, or the start cursor if nothing was sent: the given `last_event_id`, or `0-0` for an earliest start.
- If the store has no `latest_cursor()`, `T` is unknown. The message is then sent after the initial replay, with `cursor` set to the last event ID sent, or `null` for a live start.
- If the subscription ends before catching up, for example with a 4410 close, no `replay_complete` is sent.

### `closing`

```json
{"control": "closing", "code": 4410, "reason": "replay_window_expired"}
```

- It is sent right before the server closes the connection with one of ReplayRail's codes (4400, 4403, 4410 or 1011), with the same code and reason as the close frame.
- It is sent only when control messages are enabled and the connection is accepted. Sending is best effort: if it fails, the close still happens.

## Authorization Hook

```python
from replayrail.integrations.fastapi import ReplayRailWebSocket


async def authorize(websocket: WebSocket, channel: str) -> bool:
    user = await current_user(websocket)
    return user is not None and user.can_read(channel)


websocket_adapter = ReplayRailWebSocket(rail, authorize=authorize)
```

- `ReplayRailWebSocket(rail, authorize=None)` takes an optional keyword-only callable. It is called as `authorize(websocket, channel)` and returns a boolean, synchronously or as an awaitable. It receives the WebSocket, so it can read headers, cookies and query parameters.
- It runs for every subscription before the connection is accepted. The order is:
  1. validate the channel;
  2. authorize;
  3. look up the cursor;
  4. accept.
  An invalid channel therefore closes with 4400 without calling the hook, and a denied client never causes a store lookup.
- If the hook returns false, the connection is accepted and then closed with the new code 4403 and reason `forbidden`, preceded by `closing` when control messages are enabled. `subscribe()` then returns normally.
- If the hook raises, the connection closes with 1011 `internal_error` and `subscribe()` raises `WebSocketDeliveryError`, like any other server error.
- The code is exported as `CLOSE_FORBIDDEN` next to the other close codes.

## Compatibility

- Without `control=1`, `control_messages=True` or `authorize`, the wire format and the close codes stay as they are.
- `subscribe()` gains the keyword-only `control_messages`, and `ReplayRailWebSocket()` gains the keyword-only `authorize`. Both default to the current behavior.
- Code 4403 appears only when an `authorize` hook is configured.

## Tests To Write

- No control messages by default, and with `control=1` set to any value other than `1`.
- With `control=1`, a backlog larger than `websocket_batch_size`: every backlog event, then `replay_complete` with the last backlog ID, then an event published after connecting.
- `replay_complete` right after accepting on a live start. Also on an empty channel with an earliest start (cursor `0-0`) and with a `last_event_id` that is already the newest event.
- `replay_complete` with a `null` cursor on a live start when the store has no `latest_cursor()`.
- `closing` before 4400, 4403, 4410 and 1011 when control messages are enabled, and never when they are disabled.
- `control_messages=True` and `False` override the query parameter.
- `authorize` returning true, false (4403), or raising (1011 and `WebSocketDeliveryError`), both as a plain function and as a coroutine.
- The hook is not called for an invalid channel, and the store is not queried when access is denied.

## Implementation Steps

1. Control messages: `replay_complete` and `closing`.
2. The authorization hook and code 4403.
3. The README documentation (close-code table, message formats, client example), in the same versions as the code.
