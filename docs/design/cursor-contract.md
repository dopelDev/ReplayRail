# Design: Cursor Contract

Status: approved on 2026-11-28 in phase A3 of `ROADMAP.md` (0.3.5), for RR-CUR-03 of the cursor review (`docs/ReplayRail_cursor_contract_and_backend_recommendations.md`). It describes the contract as it held in 0.3.4. Phase A4 made the changes it decided, together with the shared tests, in 0.3.6.

## Goals

- One written contract for cursors, followed by the stores, the WebSocket adapter, the tests and the clients.
- Guarantees kept apart from known limits, with each limit assigned to the phase that takes it up.
- No behavior change in this phase.

## Terms

| Term | Meaning | Not to be used as |
|---|---|---|
| `ReplayEvent.id`, the position | Where the event sits in its channel's history. The store assigns it. | An identity across channels or stores, a business time, or a count of events. |
| Cursor | A position used to resume: the client sends it back as `last_event_id`. | |
| `event_id` | The event's logical identity, chosen by the publisher. It can exist before the event is published. | A cursor. |
| `last_event_id` | The position of the last event the client has applied. | Proof that the server sent each event only once. |
| `created_at` | When the event was created, for tracing. | The order of the history. |
| `latest_cursor(channel)` | The newest position of the channel, or `0-0` when the channel has no events. | The progress of any client. |

The same `event_id` can appear at two positions: when it is published without idempotency, or again after its idempotency window ends (`docs/idempotency.md`).

## The Guarantee

For a channel and a cursor that belongs to the channel's retained history, ReplayRail returns every later event of that channel, in order and without gaps. Otherwise it raises an error that tells the client to resynchronize. It never returns a batch that silently skips events.

- The guarantee holds within the retention window, and only as far as the store's durability goes.
- It is not exactly-once delivery. A client that reconnects receives again the events it received but did not record as applied (see Client Rules).
- It covers only the cursors that a store can recognize as outside its history. The cases it cannot recognize are listed in What A Cursor Belongs To.

## Order

- Order is per channel. Within a channel, positions only grow, in the order in which publishes become visible: once a reader has seen a position, no event appears later at a smaller one.
  - Memory: positions come from the process clock. A4 fixes the case of the clock going back (see Backends).
  - Redis: each `XADD` entry gets an ID greater than the stream's last one.
  - PostgreSQL: the channel's row lock serializes publishes until they commit, so position order is commit order, and a rollback leaves no gap.
- Positions are not consecutive. A jump such as `1795904914259-0` to `1795904914301-0` does not mean that events were lost, because positions follow the clock. Losses are detected through retention, never through arithmetic on positions.
- Positions of different channels cannot be compared, even within one store.
- The order is the order of publishing, not the causal order of the business operations behind it. An application that needs that order defines it itself, for example with versions per entity or in its outbox.

## Cursor Values

Every store uses `<milliseconds>-<sequence>` positions today, the format of Redis stream IDs.

| `after` | `replay()` | `read()` | WebSocket `last_event_id` |
|---|---|---|---|
| `None` | From the oldest retained event. | Not allowed: `read()` needs a cursor. | Missing: `default_start_position` decides. `earliest` replays from the oldest retained event; `latest`, the default, starts live. |
| `0-0` | From the oldest retained event, and never expired. | The same. | A replay from the oldest retained event, never closed with 4410. |
| `$` | Returns nothing. | Reads after the newest event at the time of that call. | A live start: the adapter resolves it once with `latest_cursor()`, before accepting. |
| A position | Events after it. | Events after it, waiting while there are none. | A replay after it, then live events. |

- `after` is exclusive: the event at the cursor is never returned. A valid cursor that sits between two positions is also fine: reading continues with the next position.
- `0-0` means "from the start". It says nothing about trimmed history: a client that connects with it receives the retained events, without an error, even if older events were trimmed.
- `$` is meant for a single read. A loop that reads with `$` on every call misses the events published between two calls, so the adapter resolves it once to a concrete position.

### Valid Cursors

Decided on 2026-11-28 and implemented in 0.3.6. A cursor is valid only if all of these hold:

- It has the form `<milliseconds>-<sequence>`, and both parts are ASCII digits (`0` to `9`).
- Neither part has leading zeros, so `00-0` and `0001-0` are invalid. The stores never produce another form. With one way of writing each position, `0-0` cannot be confused with a padded copy.
- Each part has at most 20 digits and fits the store's range. The memory and Redis stores take up to 2^64 − 1, since a Redis stream ID is two 64-bit integers [1]. The PostgreSQL store takes up to 2^63 − 1, the largest `bigint` [2].

An invalid cursor raises `InvalidCursorError` before any query, and the WebSocket adapter closes with 4400 `invalid_cursor`, whichever the store.

Before 0.3.6, a probe of 0.3.4 on 2026-11-28 found this instead:

| `last_event_id` | Memory | Redis | PostgreSQL |
|---|---|---|---|
| Non-ASCII digits, such as `١٢٣-٠` | 4410 | 1011 | 4410 |
| More than 4300 digits, which `int()` rejects with a `ValueError` | 1011 | 1011 | 1011 |
| A part of 2^64 (2^63 for PostgreSQL) | Accepted, as a cursor ahead of the history | 1011 | 1011 |
| `00-0`, after a trim | 4410 | 4410 | 4410 |

A 1011 tells the client to retry with the same cursor, so a malformed cursor made the client retry forever.

## `latest_cursor()`

- It returns the newest position of the channel, or `0-0` for a channel without events. It returns only the positions of published events, never one that a publish has taken but not yet committed.
- Its result only grows, so a read after it returns only events published after the lookup.
- The adapter uses it in three places:
  - for a live start, as the cursor to read after;
  - for a replay start with control messages or an observer, as the catch-up target `T` of `replay_complete` (`docs/design/websocket-protocol.md`);
  - with fanout, as the position where a channel's shared loop starts (`docs/design/fanout.md`).
- A store without `latest_cursor()` gets `$` instead, which it resolves again on every read, so events published between two reads can be missed. Phase B2 makes the method required.

## Retention And Expiry

- A position older than the oldest retained event raises `ReplayWindowExpiredError`, and the adapter closes with 4410 `replay_window_expired`.
- The check is conservative. A cursor at the last trimmed event also counts as expired, although no later event was lost, because the retained history cannot tell the two cases apart.
- `None` and `0-0` never expire.
- Each batch is checked. A trim that runs during a replay cannot make the batch skip events: the batch comes back complete, or the call raises. Each store gets there in its own way:
  - Memory: nothing is awaited between the check and the read.
  - PostgreSQL: the check and the read share one snapshot, since 0.3.3.
  - Redis `replay()`: the batch is read first and checked after, since 0.3.4. Trimming only removes the oldest entries [3], so a cursor that is still retained after the read proves that the batch has no gap. A trim between the two calls can only make the check raise.
  - Redis `read()` waits with `XREAD`, and checks retention only when a batch comes back full. A trimmed cursor always yields a full batch as long as every process that publishes to the channel keeps at least as many events as a read asks for. Since 0.3.6, `ReplayRailConfig` rejects a `max_stream_length` below `websocket_batch_size` or `default_replay_limit`, the limits that the adapter and `ReplayRail.read()` use. This was decided on 2026-11-28. The check covers one process's configuration only. A publisher configured elsewhere, or a direct `read()` with a larger `limit`, stays the application's responsibility.
- A history deleted outside ReplayRail is not detected, for example a Redis key removed with `DEL` or trimmed to zero entries. With no event left, a store cannot tell it from a channel that never had events. See What A Cursor Belongs To.

## From Replay To Live

`docs/design/websocket-protocol.md` and `docs/design/fanout.md` define the handoff. In terms of cursors:

- The subscription's cursor `C` starts at the client's `last_event_id`, at `0-0` for an earliest start, or at the live cursor. Each event sent moves `C` to that event's position.
- Before accepting, the adapter may look up the target `T` with `latest_cursor()`. `replay_complete` is sent once, after every event up to `T` and before any later event. It is never sent while events up to `T` are still pending, and never after a 4410.
- With fanout, the subscriber catches up alone with `replay()` and joins the channel's loop at the loop's position `B`. It then replays the gap from `C` to `B`, and skips every queued event whose position is not greater than `C`. Positions only grow within a channel, so this leaves no gap and no duplicate.
- Without fanout, the subscription reads after `C` with `read()` until the client leaves.
- Within one subscription, each event after the start is sent once, in order.

## Close Codes And The Cursor

| Code | What it says about the cursor | What the client does |
|---|---|---|
| 4400 `invalid_cursor` | The cursor is not valid (see Valid Cursors). | Fix the request. Retrying with the same cursor fails again. |
| 4410 `replay_window_expired` | The cursor is older than the retained history, either at connection time or while catching up. | Resynchronize (see Client Rules). |
| 4429 `slow_consumer` | The client fell behind its channel's shared loop. Its cursor is still good. | Reconnect with the last applied cursor. |
| 1011 `store_error`, `internal_error` | The store or the server failed. The cursor is still good. | Reconnect with the last applied cursor, after a delay. |

Since 0.3.6, the cursor itself can no longer cause a 1011.

## Client Rules

- Keep the `id` of the last event the client has applied, not of the last one it received. When events are applied concurrently, never move past an earlier event that is still pending.
- Treat a cursor as an opaque string. Do not parse it, compare it, compute with it, or turn it into a JavaScript `Number`. Send it back exactly as received, URL-encoded in the query string.
- After a reconnect, any event that the client received but did not record as applied arrives again. Drop duplicates by `event_id`, or make applying an event idempotent.
- After a 4410, resynchronizing means getting a new state together with the cursor that matches it. Reloading the state and then reconnecting live is not enough on its own: events published between the two steps can be lost or applied twice. Two ways are safe:
  - The application's API returns its state together with the position of the last event that state includes, for example from a read model that stores the `id` of each event it applies. The client reconnects with that cursor.
  - The client connects first with `last_event_id=$`, a live start, and keeps the events that arrive once the connection is open. It then loads the state from the API, and applies only the kept events that the state does not include yet, recognized by entity version or by `event_id`.
- Before 0.3.6 the README said "Reload the current state from your API, then reconnect without `last_event_id`", which left that gap open. 0.3.6 rewrote that advice and its example.

## What A Cursor Belongs To

A cursor is a position in one channel's history, in one store. It does not carry over to other channels, stores or backends, even when they share the format: a Redis cursor means nothing to the PostgreSQL store, and the reverse holds too.

Today's cursors carry neither the channel nor a generation of the history, so a store cannot tell where a cursor came from. None of these cases is detected. Phase B1 (step 8 of the roadmap, RR-CUR-04) takes them up; this was decided on 2026-11-28.

| Case | What happens today |
|---|---|
| A cursor from another channel | It is used as a position in this channel. |
| A cursor ahead of the newest event, made up or from another channel | No error. The subscription waits, and every event at a smaller position is skipped. New events still arrive, because their positions come from the clock and are larger. |
| A history restored from a backup, or rewound by a Redis failover that lost writes | Clients may hold cursors ahead of the restored history. They get no signal to resynchronize, although the events after the restore point are gone. |
| A history deleted outside ReplayRail: `DEL`, `XTRIM` to zero, `TRUNCATE` | No error. Reading continues as if the channel had never had events. |
| A history recreated under the same name | Its new positions are read as if they continued the old history. |

Since 0.3.11, `replay()` detects a cursor ahead of the newest event, and one into a deleted or recreated history. It raises `CursorOutsideHistoryError`, and the adapter closes with 4410 `cursor_outside_history`. A cursor from another channel inside this channel's range is still not detected, and neither is a restored history once newer events have passed the cursor; see `docs/design/cursor-scope.md`.

A cursor is not a credential. The `authorize` hook decides access before any cursor is used, and a valid cursor grants no access to a channel.

## Backends

### Memory

- Positions come from the process clock, which every channel of the instance shares. The history is lost when the process ends, so the memory store is for tests and development, not for durability.
- Nothing is awaited between the retention check and the read.
- Finding, fixed in 0.3.6: when the wall clock goes back, the next position can be smaller than the previous one, which breaks the order. A new position must never be smaller than the last one, as in PostgreSQL's `GREATEST`.

### Redis Streams

- Positions are stream IDs from `XADD` with `*`, and each part is a 64-bit integer [1].
- Retention is `MAXLEN`, exact or approximate. Approximate trimming keeps at least as many entries as asked [3].
- `replay()` reads, then checks; `read()` checks full batches. See Retention And Expiry.
- Persistence, replication and eviction decide what survives a restart. A restart without persistence, a failover to a replica that lagged, or an evicted key rewinds or deletes the history without a trace in the cursors. These are the restore cases of What A Cursor Belongs To.

### PostgreSQL

- Positions come from the database clock under the channel's row lock. They grow even if the clock goes back, follow commit order, and leave no gap after a rollback (`docs/design/postgresql.md`).
- Retention deletes the oldest events beyond `maxlen`. The check and the read share one snapshot.
- A database restored from a backup, or a truncated table, is a restore case of What A Cursor Belongs To.

## Custom Stores

A store keeps this contract if it does the following:

- It assigns valid positions that only grow within a channel.
- It treats `after` as exclusive, and handles `None`, `0-0` and `$` as in Cursor Values.
- It checks retention for each batch, without letting a concurrent trim open a gap.
- It raises `InvalidCursorError` for an invalid cursor and `ReplayWindowExpiredError` for an expired one.
- It gives `block_ms` the meaning of `EventStore.read()`.
- It implements `latest_cursor()`.

`tests/test_store_contract.py` checks the shared behaviors: add the store's factory to its `new_store` fixture.

## Tests In A4 (0.3.6)

The checklist of section 8.1 of the review, mapped to this contract:

| Checklist item | In A4 |
|---|---|
| Concurrent publishes: order per channel, without gaps or duplicate positions | New shared test. PostgreSQL already has one. |
| Batches: exclusive `after`, the limit, the last cursor, no gaps between batches | New shared test that pages through a history. `after` and the limit are already tested. |
| `latest_cursor()` matches the visible history and never returns an uncommitted position | The newest and empty cases are already tested. New PostgreSQL test with a publish in flight. |
| Earliest and latest starts, `$` resolved once, `0-0` | `$` and both starts are already tested. New shared test: `0-0` after a trim returns the retained events. |
| Publishes during replay, at the cut-off and during the handoff to live | Already tested in `test_websocket_delivery.py`: an event published while accepting, during the catch-up, and in the batch that crosses `T`. |
| `replay_complete` after the history and before later events | Already tested (`test_replay_complete_*`). |
| Retention between the check and the read, and between batches | Done in A1 and A2. |
| Retention with a partial batch, an empty batch and a fully deleted history | Done in A2. The deleted history is a documented limit, with a test that records it. |
| A cursor before the window, at the newest event, and ahead of it | Before the window and at the newest event are already tested. Ahead of it: a test records the limit, for B1. |
| Legitimate jumps between positions | New shared test: a cursor between two positions continues with the next event. |
| Malformed, oversized and out-of-range cursors | Tests and the fix of Valid Cursors. |
| Cursors from other channels, namespaces and generations | A documented limit, for B1. |
| Reconnecting from the last applied event | New adapter test: reconnecting with an earlier cursor delivers the events after it again. |
| Slow consumer, 4429 and catch-up; expiry during recovery, with 4410 | Already tested. A2 added the 4410 during the catch-up. |
| Restart, backend disconnect and recovery with the same history; invalidation when continuity is lost | New shared test: a second store on the same Redis or PostgreSQL storage continues from a cursor (the memory store loses its history, as documented). Store failures (1011) and the PostgreSQL listener are already tested. Invalidation is for B1. |
| Retried publishes with a stable `event_id` | Already tested in the shared suite. The Redis TTL and PostgreSQL expiry belong to A5. |
| Cursors from the previous version | New shared test: the positions each store produces pass the stricter validation. |

Section 8.2 of the review adds these cases, with these outcomes:

- Memory: the clock going back (fix and test in A4).
- Redis: the trims are covered by A2, and a recreated key is a documented limit (B1).
- PostgreSQL:
  - the clock going back: a new test moves the channel's last position into the future, and the next position must follow it;
  - a pool of one connection: a read that waits holds one connection to listen and needs another to query. Since 0.3.6 it raises `StoreError` instead of waiting forever.

## Changes In A4 (0.3.6)

1. `parse_stream_id` accepts only valid cursors (Valid Cursors), and the PostgreSQL store rejects parts above 2^63 − 1 with `InvalidCursorError`.
2. `ReplayRailConfig` rejects a `max_stream_length` below `websocket_batch_size` or `default_replay_limit`.
3. The memory store's positions never go back with the clock.
4. The tests listed in Tests In A4.
5. The README covers valid cursors, the client rules and the resynchronization after 4410. Its close-code table also says that 4400 covers out-of-range cursors and that a 1011 never comes from the cursor.
6. A PostgreSQL read that waits, on a pool of one connection, raises `StoreError`.

## Compatibility

- Phase A3 changed no code.
- In 0.3.6:
  - A cursor that is not in the valid form closes with 4400. Before, it closed with 4410 or 1011, or was accepted as a cursor ahead of the history. ReplayRail never produced such a cursor, so only cursors written by hand are affected.
  - A configuration with `max_stream_length` below `websocket_batch_size` or `default_replay_limit` raises `ReplayRailError` when it is created. The defaults (10 000, 100 and 100) are not affected.
  - A PostgreSQL read that waits, on a pool of one connection, raises `StoreError`. Before, it waited forever.

## Sources

[1] https://redis.io/docs/latest/commands/xadd/: "Both numbers are 64-bit integers." Accessed 2026-11-28. A probe against Redis 8.12.0 accepted a part of 2^63 and rejected one of 2^64.

[2] https://www.postgresql.org/docs/current/datatype-numeric.html: `bigint` ranges from -9223372036854775808 to +9223372036854775807, and "Attempts to store values outside of the allowed range will result in an error." Accessed 2026-11-28.

[3] https://redis.io/docs/latest/commands/xtrim/: "XTRIM trims the stream by evicting older entries (entries with lower IDs) if needed", and with approximate trimming the stream keeps "at least the `threshold`". Accessed 2026-11-28.

The probes ran on 2026-11-28 against 0.3.4, with Redis 8.12.0 and PostgreSQL 19.0, in a throwaway test container.
