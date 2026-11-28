# Design: Observability Hooks

Status: approved on 2026-11-28. The core hooks (`published`, `replayed`, `failed`) are implemented in 0.2.24; the WebSocket hooks are not implemented yet. This is step 2 of `ROADMAP.md`.

## Goals

- Let an application count publishes, replays, deliveries, closes and failures, and measure delivery latency, with the metrics library of its choice.
- Never let an observer slow down or break a publish or a delivery.
- Cost nothing when no observer is configured.

## API

```python
from replayrail import Delivered, Published, ReplayRail, ReplayRailObserver


class Metrics(ReplayRailObserver):
    def published(self, published: Published) -> None:
        PUBLISHED.labels(published.event.channel).inc()

    def delivered(self, delivered: Delivered) -> None:
        LATENCY.labels("replay" if delivered.replay else "live").observe(delivered.latency_seconds)


rail = ReplayRail(store, observer=Metrics())
```

- `ReplayRailObserver` is a base class whose methods do nothing. An observer subclasses it and overrides only the methods it needs.
- Each method receives one frozen dataclass. New information is added as new fields, so existing observers keep working when ReplayRail grows.
- The observer is configured once, as `ReplayRail(store, observer=...)`. It is available as `rail.observer`, and `ReplayRailWebSocket` uses it for everything it delivers. It defaults to `None`, which skips every call.
- `ReplayRailObserver` and the dataclasses are exported from `replayrail`.

## Observations

| Method | Dataclass fields | When |
|---|---|---|
| `published` | `event` | `publish()` or `publish_event()` returned the stored event, including a deduplicated one |
| `replayed` | `channel`, `after`, `count` | `replay()` returned `count` events |
| `subscribed` | `channel`, `live` | a WebSocket subscription passed its checks and was accepted; `live` is true for a live start |
| `delivered` | `channel`, `event`, `latency_seconds`, `replay` | an event was sent to a WebSocket client |
| `closed` | `channel`, `code`, `reason` | ReplayRail closed a connection with one of its codes, including rejections before delivery |
| `unsubscribed` | `channel` | a subscription reported by `subscribed` ended, for any reason |
| `failed` | `operation`, `channel`, `error` | `publish()`, `replay()` or `read()` raised `StoreError` or an exception that is not a `ReplayRailError`; `operation` is the method name |

- `subscribed` and `unsubscribed` always come in pairs, so `subscribed - unsubscribed` is the number of active subscriptions. A connection rejected before delivery (4400 or 4403) reports only `closed`.
- `failed` is not called for client-side conditions, such as invalid input, expired cursors or duplicate events. Failures inside the WebSocket adapter that do not come from those three methods appear as `closed` with code 1011. `subscribe()` raises `WebSocketDeliveryError` for them, as it does today.

## Delivery Latency

- `latency_seconds` is the time from the event's `created_at` to the moment it is sent, using the server's clock. Clock differences with the publisher can make it negative; it is reported as measured.
- `replay` is true for events the client missed while away, and false for events published after the subscription started. The boundary is the catch-up target `T` from `docs/design/websocket-protocol.md`, the newest event ID when the subscription started. An event is a replay event if its ID is not greater than `T`.
- When an observer is configured, `T` is looked up for replay starts too: one `latest_cursor()` call per subscription. On a live start every event is live. When the store has no `latest_cursor()`, the events of the initial replay count as replay events.

## Observer Errors

- Observer methods are synchronous. They should only record values, not perform slow I/O.
- If an observer method raises, ReplayRail logs the exception with `logging.getLogger("replayrail")` at ERROR level, with the traceback, and continues with the operation.
- ReplayRail adds no logging handler. Without any logging configuration, Python prints such records to standard error.

## Compatibility

- Without an observer, behavior and cost are unchanged.
- With an observer, replay starts make one extra `latest_cursor()` call per subscription.
- `ReplayRail()` gains the keyword-only `observer`.

## Tests To Write

- `published` receives the stored event. It is not called when the publish fails, and a `StoreError` reports `failed` with `operation="publish"`.
- `replayed` reports the count. Store failures in `replay()` and `read()` report `failed`, and an invalid cursor or an expired window does not.
- `subscribed` is reported for live and replay starts, and `unsubscribed` pairs with it after a disconnect, a close and a store failure.
- `delivered` reports latency and the `replay` flag across the boundary: backlog events are `replay=True`, and an event published after connecting is `replay=False`.
- `closed` is reported for 4400, 4403, 4410 and 1011. A rejection before delivery reports `closed` without `subscribed`.
- An observer method that raises is logged under the `replayrail` logger, and the publish or delivery still completes.
- With no observer, nothing is looked up or called.

## Implementation Steps

1. The observer module and the core hooks: `published`, `replayed`, `failed`.
2. The WebSocket hooks: `subscribed`, `delivered`, `closed`, `unsubscribed`.
3. The README documentation, in the same versions as the code.
