# Design: Per-Channel Fanout

Status: approved on 2026-11-28, not implemented yet. This is step 3 of `ROADMAP.md`.

## Goals

- Read each channel once per process, instead of once per WebSocket subscriber.
- Keep the delivery guarantees: every subscriber receives every event after its start position, in order, without gaps or duplicates.
- Never let one slow subscriber hold back the others.

## Activation

- Fanout is on by default. `ReplayRailWebSocket(rail, fanout=False)` keeps one read loop per subscription, as before.
- Each `ReplayRailWebSocket` instance has its own loops, and nothing is shared across processes. An application creates the adapter once, as the README and the example do; an adapter created per connection shares nothing.
- The shared loop starts at the newest event ID, so a store without `latest_cursor()` keeps one read loop per subscription.

## The Shared Loop

- A channel's loop starts when its first subscriber joins, and stops as soon as the last one leaves. Nothing keeps running while a channel has no subscribers.
- It starts at the newest event ID, which the subscriber that starts it looks up with `latest_cursor()`. It never starts at a cursor a client sent, so no client can make it skip events that others need.
- It reads with `read(channel, after=B, block_ms=websocket_read_block_ms, limit=websocket_batch_size)`, where `B` is the last ID it has read. It puts each batch in every subscriber's queue and moves `B` forward in one step, with nothing awaited in between.
- It never waits for a subscriber. A subscriber whose queue is full is marked slow; see below.

## Joining a Channel

The initial replay and the authorization, control-message and observer behavior stay as they are. Every subscriber has its own cursor `C`: the ID of the last event it was sent, or its start position. Live delivery then works like this:

1. Catch up alone. A subscription with a replay keeps calling `replay(channel, after=C, limit=websocket_batch_size)` until a replay, the initial one included, comes back with fewer events than requested. `C` is then close to the newest event. A live start skips this step.
2. Join. If the channel has a loop, the subscriber joins it and records its position `B` in the same step. asyncio runs one task at a time, so no event can slip in between. Otherwise the subscriber looks up the newest event ID and starts a loop there, unless another subscriber started one during the lookup, in which case it joins that one. From then on, every event after `B` reaches the subscriber's queue.
3. Close the gap. If `C` is behind `B`, the subscriber replays from `C` until `C` reaches `B` or a replay returns nothing. These are the few events published while it was catching up and joining.
4. Follow the loop. The subscriber takes events from its queue and skips every event whose ID is not greater than `C`. Stream IDs only grow, so this removes the overlap between steps 3 and 4 without leaving a gap.

- The same steps cover reconnects with `last_event_id`, earliest starts and live starts. For a live start, `C` is the live cursor, which can be ahead of `B` or behind it.
- Catching up before joining keeps the queue for live events. A client that reconnects with a large backlog does not fill its queue while it catches up, so it is not mistaken for a slow subscriber. A subscriber that never catches up, because events arrive faster than it can receive them, keeps making its own replay calls, as it would keep making its own reads without fanout.
- `replay()` never blocks with any store, and it detects a trimmed cursor (4410) on every call.
- `replay_complete` is sent at the same point as without fanout, because it depends only on the events a subscriber is sent. Where an empty read triggers it without fanout, the short replay that ends step 1 does.

## Slow Subscribers

- Each subscriber's queue holds at most `ReplayRailConfig.websocket_fanout_queue_size` events (default 1000, greater than zero). The loop delivers a whole batch at once, so the limit is never below `websocket_batch_size`: a smaller setting counts as `websocket_batch_size`.
- When the loop finds a subscriber's queue full, it stops filling that queue and marks the subscriber slow. Before its next send, the subscriber closes with the new code 4429 and reason `slow_consumer`, preceded by `closing` when control messages are on, and the observer receives `closed` with 4429. The code is exported as `CLOSE_SLOW_CONSUMER`.
- The client reconnects with its last cursor and catches up from the stream, so nothing is lost. The other subscribers are not affected.

## Failures

- If the loop's `read()` raises, the loop ends and every subscriber that joined it receives the same exception. Each one closes with the code it would use without fanout: 1011 for a store error, 4410 for an expired cursor. An exception that looks like a disconnect still ends a subscription quietly, as it does today.
- The rail reports `failed` once per loop failure, not once per subscriber. Subscribers still catching up are not affected, and the next one to join starts a new loop.

## Store Calls

- Without fanout, each subscription does its replay and then one `read()` per batch or block timeout.
- With fanout, each channel does one `latest_cursor()` when its loop starts and then one `read()` per batch or block timeout for all its subscribers. A subscriber adds only its own calls up to step 3: the lookups before accepting, the initial replay and the catch-up replays.

## Compatibility

- This changes the default behavior of `ReplayRailWebSocket`. A subscriber that falls more than `websocket_fanout_queue_size` events behind the live stream is now closed with 4429, instead of lagging on its own loop. Clients should handle 4429 like 1011: reconnect with the last cursor.
- A subscription catches up with `replay()` instead of `read()`, so the observer receives one `replayed` per catch-up batch, where today those reads report nothing.
- `fanout=False` restores the previous behavior exactly.
- `ReplayRailConfig` gains `websocket_fanout_queue_size`, and `ReplayRailWebSocket()` gains the keyword-only `fanout`.

## Known Issue Found While Designing

This issue predates fanout and is not caused by it.

- The `block_ms` argument of a store's `read()` means opposite things in the two stores. In Redis, `None` returns at once and `0` blocks until an event arrives. In memory, `None` blocks until an event arrives and `0` returns at once.
- `ReplayRail.read()` passes `websocket_read_block_ms` to the store, and the config accepts 0. With the memory store and `websocket_read_block_ms=0`, every live read returns at once without yielding to the event loop, so a single live subscription stalls the whole process.
- Checked on 2026-11-28 in the test image (Python 3.14):
  - during 2000 empty memory reads with `block_ms=0`, another task never ran;
  - 2 s after a live subscription started with `websocket_read_block_ms=0`, a heartbeat task had not run again.
- Catch-up uses `replay()`, so it does not depend on this. The shared loop would have the same problem as today's per-subscription loop. The fix is a separate step.

## Tests To Write

- Two subscribers on one channel share one read loop and receive the same live events, in order.
- A subscriber that reconnects with a backlog larger than a batch catches up, joins and then receives every event once, in order, including events published while it caught up and while it joined.
- Live starts whose cursor is ahead of the loop and behind it.
- A cursor ahead of every event does not move the loop: the other subscribers keep receiving.
- A slow subscriber (a queue of 2 events, batches of 1 and a send that blocks) closes with 4429 while another one keeps receiving, and the observer sees `closed` with 4429.
- The loop stops reading when its last subscriber leaves, and the next subscriber starts a new loop.
- A store failure in the loop closes every joined subscriber with 1011 and reports `failed` once.
- `replay_complete` arrives at the same point with and without fanout, including when the target is never reached.
- A store without `latest_cursor()` and `fanout=False` both keep one loop per subscription.
- The existing delivery tests pass with fanout on. A test that depends on one read loop per subscription runs with `fanout=False` instead, and the implementation lists it.

## Implementation Steps

1. The shared loops, the catch-up and join, the slow-subscriber limit with 4429, and the fallbacks, on by default.
2. The README documentation (close-code table, the setting and the opt-out), in the same version as the code.
