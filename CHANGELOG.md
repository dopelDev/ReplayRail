# Changelog

All notable changes to ReplayRail are documented in this file.

## 0.3.11 - 2026-11-28

### Added

- `CursorOutsideHistoryError`, a subclass of `ReplayWindowExpiredError` exported from
  `replayrail`. `replay()` raises it in every store when a cursor is outside the channel's
  current history (RR-CUR-04 in the cursor review, phase B3 of the roadmap,
  `docs/design/cursor-scope.md`):
  - the cursor is ahead of the channel's newest event, which covers a channel with no
    events, a history deleted with Redis `DEL` or `XTRIM` to zero, and a recreated
    history while it is still empty;
  - or, in PostgreSQL, no event is left but the channel's row remembers a later position,
    as after a `TRUNCATE`.
- The WebSocket adapter closes with 4410 and the new reason `cursor_outside_history`. A
  client that treats 4410 as "resynchronize" needs no change.

### Changed

- A cursor that `replay()` used to answer with an empty batch, because it was ahead of the
  history, now raises. Code that catches `ReplayWindowExpiredError` catches it too.
  `read()` does not check, because the adapter always replays a client's cursor first.
- The tests that recorded these cases as known limits in 0.3.4 and 0.3.6 now check the
  detection. New tests pin the limits that stay: a cursor from another channel inside this
  channel's range, documented with a restored history in `docs/design/cursor-scope.md`.

## 0.3.10 - 2026-11-28

### Added

- `replayrail.cursors`, with the `CursorCodec` protocol: `validate(channel, cursor)` and
  `compare(channel, left, right)`. It also has `MsSeqCodec` and `MS_SEQ`, the
  `<milliseconds>-<sequence>` codec, and `ChannelCursors`, which handles the `0-0` and `$`
  sentinels before asking a codec (RR-CUR-05 in the cursor review, phase B2 of the
  roadmap).
- Each bundled store has a `cursor_codec`: `MS_SEQ` for the memory and Redis stores, and
  an `MsSeqCodec` limited to `bigint` for PostgreSQL. A store without one gets `MS_SEQ`.
- `ReplayRail.cursor_codec` and `ReplayRail.channel_cursors(channel)`.

### Changed

- `ReplayRail.replay()` and `read()` validate cursors with the store's codec, and the
  WebSocket adapter compares positions with it. That covers the fanout's gap replay and
  skip filter, the replay flag of `delivered`, and where `replay_complete` goes. So the
  core no longer parses `<milliseconds>-<sequence>`, and a store can use positions of its
  own. Today's cursors are unchanged.

### Deprecated

- A `ReplayRail` built on a store without `latest_cursor()` emits a `DeprecationWarning`.
  ReplayRail 0.4.0 will require the method.

## 0.3.9 - 2026-11-28

### Added

- Added the design of cursor scope and interpretation in `docs/design/cursor-scope.md`
  (RR-CUR-04 and RR-CUR-05 in the cursor review), approved on 2026-11-28:
  - cursors stay native `<milliseconds>-<sequence>` strings, and only the store
    interprets them, through a `CursorCodec` per store;
  - a cursor outside the channel's current history raises `CursorOutsideHistoryError` and
    closes a WebSocket with 4410 `cursor_outside_history`. That covers a cursor ahead of
    the newest event, and one into a deleted history;
  - a store without `latest_cursor()` gets a `DeprecationWarning` in 0.3.10, and the
    method becomes required in 0.4.0.

  Nothing is implemented yet.

## 0.3.8 - 2026-11-28

### Changed

- The package description no longer says "powered by Redis Streams": it names Redis
  Streams and PostgreSQL, and the keywords gain `postgresql` (RR-DOC-01 in the cursor
  review). PyPI shows the new description from the next published version.
- The README has a "Stores And Their Limits" section that describes the Redis, PostgreSQL
  and memory stores, with their limits. Its "Known Limitation" section adds the cases that
  cursors cannot detect.

## 0.3.7 - 2026-11-28

### Upgrading

- `PostgresEventStore` has a new index, `<prefix>_event_ids_expires_at`, and
  `create_tables()` adds it. If you create the tables with your own migrations, apply the
  new statement that `schema_sql()` returns. For the default prefix it is:

  ```sql
  CREATE INDEX IF NOT EXISTS replayrail_event_ids_expires_at
      ON replayrail_event_ids (expires_at) WHERE expires_at IS NOT NULL;
  ```

### Fixed

- `PostgresEventStore` never deleted the `event_id` rows whose idempotency window had
  ended, so `replayrail_event_ids` grew forever (RR-IDEM-01 in the cursor review). Now the
  store's first idempotent publish, and every 100th one after it, deletes up to 1000 of
  them.
  - The delete runs after the publish has committed, outside the channel's lock.
  - A row still in its window, or without expiry, is never deleted.
  - It adds about 10 µs to the median idempotent publish. Deleting on every publish would
    have added about 195 µs.

### Added

- Tests for the PostgreSQL cleanup: the batches, the rows still in their window, and an
  `event_id` that publishes again once its window ends.
- Tests for the Redis idempotency TTL, with and without expiry.

### Changed

- `docs/idempotency.md` now covers the memory, Redis and PostgreSQL stores: how long
  deduplication lasts in each, and how that window compares with retention. The README's
  "Redis idempotency" section is now "Idempotency".

## 0.3.6 - 2026-11-28

### Fixed

- Malformed and out-of-range cursors now raise `InvalidCursorError` in every store, and a
  WebSocket closes with 4400 `invalid_cursor`. Only the valid form of
  `docs/design/cursor-contract.md` is accepted:
  - ASCII digits without leading zeros;
  - at most 20 digits per part;
  - each part within the store's range: 2^64 − 1, or 2^63 − 1 in PostgreSQL.

  Before, such a cursor closed with 4410, or with 1011, which made clients retry forever, or
  it was taken as a cursor ahead of the history. `00-0` is no longer taken for a trimmed
  cursor.
- The memory store's positions no longer go back when the wall clock does, which broke the
  order of a channel.
- A `PostgresEventStore` read that waits, on a pool of one connection, raises `StoreError`
  instead of waiting forever.

### Changed

- `ReplayRailConfig` rejects a `max_stream_length` below `websocket_batch_size` or
  `default_replay_limit`. The Redis store's `read()` checks retention only on full batches,
  so a channel must keep at least as many events as a read asks for. The defaults are not
  affected.
- The README gives the client rules for cursors, and a safe way to resynchronize after a
  4410: load the state together with the cursor it reflects, then reconnect with that
  cursor. Its browser example now does that, and URL-encodes the cursor.

### Added

- Shared tests for the cursor contract (phase A4 of the roadmap, RR-CUR-03):
  - concurrent publishes, paging through a history, a cursor between two positions, and
    the zero cursor after a trim;
  - positions that pass the stricter validation, and a second store on the same storage;
  - a cursor ahead of the newest event, a known limit that step 8 of the roadmap takes up.
- Tests for a PostgreSQL publish that has not committed yet, a database clock behind the
  channel's last position, and a client that reconnects with an earlier cursor.

## 0.3.5 - 2026-11-28

### Added

- Added the cursor contract in `docs/design/cursor-contract.md` (RR-CUR-03 in the cursor
  review). It covers:
  - the guarantee: every later event of the channel, in order and without gaps, or an
    error that asks for a resynchronization;
  - order per channel, the meaning of `None`, `0-0`, `$` and a position, and
    `latest_cursor()`;
  - retention in each store, the handoff from replay to live and the close codes;
  - the client rules, and the limits that step 8 of the roadmap takes up.

  Nothing is implemented yet.

### Notes

- The design records what a probe of 0.3.4 found. Phase A4 fixes all of it:
  - malformed or out-of-range cursors close with 4410 or 1011 instead of 4400;
  - `00-0` is not treated as the `0-0` sentinel;
  - the memory store's positions can go back with the wall clock;
  - the README's advice after a 4410 leaves a gap between reloading the state and
    reconnecting.

## 0.3.4 - 2026-11-28

### Fixed

- `RedisStreamStore.replay()` could drop events silently. It checked retention before
  reading the batch with `XRANGE`, so a publish that trimmed the stream between the two
  commands made the batch skip events with no error. It now reads the batch first and
  checks retention after it, as `read()` already did (RR-CUR-02 in the cursor review).
  Trimming only removes the oldest entries, so a cursor still retained after the read
  means the batch has no gap, and a trim between the two commands can only raise
  `ReplayWindowExpiredError`. The fanout catch-up uses `replay()`. A deterministic test
  pauses the store's client between the two commands to reproduce it.

### Added

- Tests, in every store, for a trim between two batches, a partial batch after the
  oldest retained event and an empty batch after the newest event.
- A trim during the fanout catch-up closes with 4410, tested with the memory and Redis
  stores.
- A Redis history deleted outside ReplayRail is not detected; a test records this known
  limit, which step 8 of the roadmap takes up.

### Changed

- The README's Retention section describes how each backend keeps a trim from making a
  batch skip events, and the limit for a history deleted outside ReplayRail.

## 0.3.3 - 2026-11-28

### Fixed

- `PostgresEventStore` could drop events silently. Its `replay()` and `read()` checked
  retention and read the batch in two statements, each with its own snapshot, so a
  publish that trimmed the channel between them made the batch skip events with no
  error. The two queries now share one short `REPEATABLE READ`, read-only transaction
  (RR-CUR-01 in the cursor review). A deterministic test pauses the store between the
  two statements to reproduce it.

### Changed

- `ROADMAP.md` lists the planned phases of steps 6 to 10, with their versions: A1 to A6
  for the 0.3.x consolidation, B1 to B3 for a backend-neutral cursor contract, and C1 to
  D3 for the NATS JetStream and Kafka/Redpanda backends.

## 0.3.2 - 2026-11-28

### Changed

- The Docker gate runs `scripts/gate.sh`. Its last check runs the test suite again,
  against the built wheel installed in a temporary virtual environment, so a module
  missing from the package fails the gate. That environment reuses the packages of the
  image, so the check downloads nothing.
- The Gitea and GitHub CI workflows run each check of the gate as its own step: pytest,
  ruff check, ruff format --check, mypy, the build, twine check and the wheel test.
- The workflows use `actions/checkout` v7 and, for publishing, `actions/setup-python`
  v7, which run on Node.js 24.

## 0.3.1 - 2026-11-28

### Added

- `docs/ReplayRail_cursor_contract_and_backend_recommendations.md`, a review, in Spanish,
  of the cursor contract and of how the backends should evolve. It proposes the
  guarantees that a cursor must keep, and lists findings by priority.

### Changed

- `ROADMAP.md` plans the next steps after that review.
  - First, testing the built package and the cursor consistency issues (P0).
  - Then, a backend-neutral cursor contract.
  - Then, the NATS JetStream and Kafka/Redpanda backends.
- `RELEASE.md` keeps one patch version per completed phase after 0.3.0.

## 0.3.0 - 2026-11-28

0.3.0 closes the 0.2.x series. On PyPI it follows 0.2.0, so the notes below sum up what
changed since then; the entries from 0.2.1 to 0.2.31 describe each change in detail.

### Upgrading from 0.2.0

- ReplayRail requires Python 3.14 or later. On older Pythons, pip keeps installing 0.2.0.
- `ReplayRailWebSocket.subscribe()` no longer lets errors escape. It accepts the
  connection, then closes it with a code and a reason: 4400 for an invalid request, 4403
  when the `authorize` hook denies it, 4410 for a cursor older than retained history,
  4429 for a subscriber that falls too far behind, and 1011 for a server error, which
  still raises `WebSocketDeliveryError`. Clients should handle them as "WebSocket Close
  Codes" in the README describes.
- A custom WebSocket object passed to `subscribe()` needs `close(code, reason)`.
  Starlette and FastAPI WebSockets already have it.
- The subscriptions to one channel share one read loop per `ReplayRailWebSocket`, so
  create the adapter once. A subscriber with more than `websocket_fanout_queue_size`
  events (1000 by default) waiting in its queue is closed with 4429.
  `ReplayRailWebSocket(rail, fanout=False)` keeps one read loop per subscription.
- Custom stores should give the `block_ms` argument of `read()` the meaning Redis
  `XREAD` gives it, and implement an async `latest_cursor(channel)`. Without that method,
  live starts can miss events and subscriptions do not share read loops. The
  repository's `tests/test_store_contract.py` checks what every store must do.
- `MemoryEventStore.read(block_ms=None)`, called directly, returns at once instead of
  waiting for an event.

### Added since 0.2.0

- WebSocket close codes, and the opt-in `replay_complete` and `closing` control messages.
- An `authorize` hook that runs before each subscription is accepted.
- Observability hooks through `ReplayRailObserver`.
- One read loop per channel, shared by its WebSocket subscribers.
- `PostgresEventStore`, with the new `postgres` extra.
- `ReplayRail.latest_cursor()`.

## 0.2.31 - 2026-11-28

### Added

- `PostgresEventStore` in `replayrail.stores.postgres`, a store for applications that
  already run PostgreSQL, with the new `postgres` extra (`asyncpg>=0.32`).
  - The application passes in its asyncpg pool. `close()` leaves the pool open.
  - Publishes to one channel run one at a time, so event IDs follow commit order
    without gaps.
  - Reads that wait for events are woken by `LISTEN/NOTIFY`, on one connection per
    store.
  - `create_tables()` creates the tables, and `schema_sql()` returns the same SQL for
    the application's own migrations.
  - The idempotency options work as in `RedisStreamStore`.
  - JSONB cannot hold the NUL character, so publishing an event that contains it raises
    `StoreError`.
- The contract test suite also runs on PostgreSQL. The Docker gate starts a
  `postgres:19` service whose data lives in memory.

## 0.2.30 - 2026-11-28

### Added

- A contract test suite, `tests/test_store_contract.py`, that runs against every store:
  the memory store always, and Redis when `REDIS_URL` is set. It covers publish and
  replay order, cursors and limits, the meaning of `block_ms` in `read()`,
  `latest_cursor()`, retention, audit fields, idempotency and the healthcheck. The
  README explains how to check a custom store with it.

### Changed

- The tests that the memory and Redis stores shared now live in the contract suite, and
  each store's own test file keeps only its specific details. The Redis idempotency
  script now also runs against a real Redis.

## 0.2.29 - 2026-11-28

### Added

- Added the design of the PostgreSQL store in `docs/design/postgresql.md`.
  - `PostgresEventStore` uses asyncpg, as the optional `postgres` extra, and writes in
    its own transactions on a pool that the application passes in.
  - A lock on each channel's row keeps IDs in commit order, without gaps.
  - LISTEN/NOTIFY wakes the reads that wait for new events.
  - The tables come from `create_tables()`, or from the documented SQL for the
    application's own migrations.
  - A contract test suite that every store runs comes first.

  Nothing is implemented yet.
- `ROADMAP.md` lists publishing inside the application's PostgreSQL transaction as an
  idea to evaluate after 0.3.0.

## 0.2.28 - 2026-11-28

### Added

- Per-channel fanout, on by default. `ReplayRailWebSocket` reads each channel once, in a
  loop that all its subscribers share, instead of once per subscription.
  - The loop starts at the newest event when the first subscriber joins, and stops when
    the last one leaves.
  - A subscriber first catches up on its own history, then follows the loop through a
    queue of its own. It still receives every event after its cursor, once and in order.
  - The loops belong to the adapter, so create it once.
- A subscriber whose queue holds more than `ReplayRailConfig.websocket_fanout_queue_size`
  events closes with the new code 4429 `slow_consumer` (`CLOSE_SLOW_CONSUMER`). The
  default is 1000, and a value below `websocket_batch_size` counts as
  `websocket_batch_size`. The client should reconnect with its last cursor, as after
  1011.
- `ReplayRailWebSocket(rail, fanout=False)` keeps one read loop per subscription, as
  before. A store without `latest_cursor()` always does.

### Changed

- A subscription catches up with `replay()` batches instead of `read()`, so an observer
  receives one `replayed` per batch.
- With fanout, a store failure in a channel's loop closes all of its subscribers with
  1011, and the observer receives `failed` once.

## 0.2.27 - 2026-11-28

### Fixed

- With the memory store and `websocket_read_block_ms=0`, a live WebSocket subscription no
  longer stalls the whole process. `MemoryEventStore.read()` now gives `block_ms` the
  meaning Redis `XREAD` gives it: `None` returns at once, `0` waits until an event
  arrives, and a positive value waits at most that many milliseconds. Before, `0`
  returned at once without yielding to the event loop.
- Closing a `MemoryEventStore` ends a waiting read with `StoreError`. Before, the read
  went back to waiting, until its timeout or, without one, forever.

### Changed

- `MemoryEventStore.read(block_ms=None)`, called directly, returns at once instead of
  waiting for an event. `ReplayRail.read()` never passes `None` to the store: without
  `block_ms`, it waits up to `websocket_read_block_ms`.
- `EventStore.read()` and the README document this meaning of `block_ms` for custom
  stores.

## 0.2.26 - 2026-11-28

### Added

- Added the design of the per-channel fanout in `docs/design/fanout.md`:
  - one shared read loop per channel, on by default, with `fanout=False` to opt out;
  - a catch-up and join that keep delivery free of gaps and duplicates;
  - a bounded queue per subscriber that closes a slow one with the new code 4429
    `slow_consumer`.

  Nothing is implemented yet.

### Notes

- The design records a known issue that predates it: with the memory store and
  `websocket_read_block_ms=0`, a live WebSocket subscription stalls the event loop.

## 0.2.25 - 2026-11-28

### Added

- The observer receives the WebSocket observations:
  - `subscribed` when a subscription is accepted and `unsubscribed` when it ends; the
    two always come in pairs.
  - `delivered` for every event sent, with `latency_seconds` and a `replay` flag that
    separates the history the client missed from newer events.
  - `closed` for every close with a ReplayRail code.
- With an observer, a subscription that starts with a replay looks up the newest event
  once more.

## 0.2.24 - 2026-11-28

### Added

- Observability hooks: `ReplayRail(store, observer=...)` takes a `ReplayRailObserver`, whose
  methods do nothing by default. It reports `published` when an event is stored,
  `replayed` with the event count after a replay, and `failed` when `publish()`,
  `replay()` or `read()` raises `StoreError` or an unexpected exception. An observer that
  raises is logged under the `replayrail` logger and never stops the operation.

## 0.2.23 - 2026-11-28

### Added

- Added the design of the observability hooks (`ReplayRailObserver`, delivery latency,
  observer error handling) in `docs/design/observability.md`. Nothing is implemented yet.

## 0.2.22 - 2026-11-28

### Added

- `ReplayRailWebSocket(rail, authorize=fn)`: an authorization hook called as
  `fn(websocket, channel)` before the connection is accepted, as a plain function or a
  coroutine. If it returns false, the connection closes with the new code 4403
  `forbidden` (`CLOSE_FORBIDDEN`); if it raises, the connection closes with 1011. An
  invalid channel is rejected before the hook runs, and a denied client never reaches the
  store.

## 0.2.21 - 2026-11-28

### Added

- Opt-in WebSocket control messages. A client connects with `?control=1`, or the
  application passes `subscribe(..., control_messages=True)`. It then also receives
  `{"control": "replay_complete", "cursor": ...}` once it has caught up with the history
  that existed when it connected, and `{"control": "closing", "code": ..., "reason": ...}`
  before a close. Without them, the connection carries only events, as before.

## 0.2.20 - 2026-11-28

### Added

- Added the design of the WebSocket control messages (`replay_complete`, `closing`) and of
  the authorization hook in `docs/design/websocket-protocol.md`. Nothing is implemented
  yet.

## 0.2.19 - 2026-11-28

### Changed

- `ROADMAP.md` sets the priorities. Before 0.3.0: the WebSocket protocol, observability
  hooks, per-channel fanout and a PostgreSQL backend. After 0.3.0: exporters and
  dashboards, NATS and Kafka backends, and a frontend client. Advanced delivery is out of
  scope.
- The README's "Intentionally Not Included" list keeps only what stays out of scope and
  points to `ROADMAP.md` for the planned items.

## 0.2.18 - 2026-11-28

### Changed

- `AGENTS.md` records the project's owner, intended users and goal, the test command, the
  CI paths, the deploy flow and the rate-limited services this repository uses.

## 0.2.17 - 2026-11-28

### Added

- Added `ROADMAP.md` with the planned features, in a suggested order that is still open.

### Changed

- `ACTION_PLAN_ReplayRail.md` is marked as historical: it was completed through v0.2.0,
  and its instructions no longer apply.

## 0.2.16 - 2026-11-28

### Changed

- The README section titles and the limitation note no longer name a version ("Included",
  "Intentionally Not Included").

## 0.2.15 - 2026-11-28

### Changed

- The test suite treats `DeprecationWarning` as an error, so a new deprecation fails the
  gate instead of piling up.
- `RELEASE.md` explains when and how to refresh `constraints-dev.txt` and
  `constraints-build.txt`.

## 0.2.14 - 2026-11-28

### Changed

- The build backend is pinned where ReplayRail is built: `constraints-build.txt` fixes
  `hatchling` 1.33.0 and its dependencies for the Docker gate and the publish workflows,
  while `[build-system]` keeps only a lower bound (`hatchling>=1.33`). Since pip 26.2,
  regular constraints files do not reach isolated builds, so the file is passed with
  `--build-constraint` and `python -m build --dependency-constraints-txt`.
- The publish workflows install pip, `build` and `twine` at the gate's versions instead of
  the latest ones, and the GitHub CI workflow runs with read-only permissions and a
  20-minute timeout.

## 0.2.13 - 2026-11-28

### Changed

- The `dev` extra uses `httpx2` instead of `httpx`, which Starlette 1.10 deprecates for its
  `TestClient`. `constraints-dev.txt` replaces `httpx` and `httpcore` with `httpx2`,
  `httpcore2` and `truststore`, adds `websockets`, and keeps every other pin.

## 0.2.12 - 2026-11-28

### Fixed

- A live WebSocket subscription (no `last_event_id` with `default_start_position="latest"`,
  or `last_event_id=$`) looks up its start before the connection is accepted. Before, an
  event published right after the client saw the connection open, but before the lookup,
  was skipped. Errors from the lookup still close the connection with a code after
  accepting it.

## 0.2.11 - 2026-11-28

### Changed

- The FastAPI example closes the rail in a `lifespan` handler instead of the deprecated
  `@app.on_event("shutdown")`, and a smoke test runs it against Redis.
- The `dev` extra includes `websockets`, which uvicorn needs to serve WebSockets; without
  it, `uvicorn examples.fastapi_app:app` answered the handshake with 404. The README says
  what to install in your own application.
- pytest-asyncio's `asyncio_default_fixture_loop_scope` is set to `"function"`, which
  removes its deprecation warning.

## 0.2.10 - 2026-11-28

### Fixed

- `ReplayRailWebSocket.subscribe()` watches the WebSocket's `receive()` for the client's
  disconnect and stops as soon as it arrives. Before, a client that disconnected from an
  idle channel left its read loop running until an event arrived or the server shut
  down; with uvicorn, the loop kept reading after the close until shutdown cancelled it.
  Messages from the client are ignored, and WebSocket objects without `receive()` keep
  the previous behavior.

## 0.2.9 - 2026-11-28

### Changed

- The README documents the WebSocket close codes (4400, 4410 and 1011) with what the
  client should do and a browser example, the live start through
  `ReplayRail.latest_cursor()` and what custom stores need for it, and how expired
  cursors are detected.

## 0.2.8 - 2026-11-28

### Fixed

- WebSocket subscriptions that start live (no `last_event_id`, or `$`) no longer miss
  events published between two reads. The integration resolves `$` once, to the newest
  event ID, through the store's optional `latest_cursor()`; third-party stores without it
  keep the previous behavior.
- `RedisStreamStore.read()` raises `ReplayWindowExpiredError` when a full batch shows that
  the cursor is older than retained history, as `MemoryEventStore.read()` already did,
  instead of skipping the trimmed events. The check runs on full batches, so it assumes
  `max_stream_length` is at least the read limit (`websocket_batch_size` for WebSockets),
  which holds for the defaults.

### Changed

- `ReplayRailWebSocket.subscribe()` accepts the connection and closes it with a code and
  a reason instead of letting errors escape: 4400 for an invalid channel or cursor, 4410
  for a cursor older than retained history, and 1011 for store failures and other server
  errors, which still raise `WebSocketDeliveryError`. The codes are available as
  `CLOSE_INVALID_REQUEST`, `CLOSE_REPLAY_WINDOW_EXPIRED` and `CLOSE_INTERNAL_ERROR` in
  `replayrail.integrations.fastapi`.
- `WebSocketLike` now requires `close(code, reason)`. Starlette and FastAPI WebSockets
  already provide it.
- A disconnect while the initial replay is being sent now ends the subscription instead
  of continuing into the live loop.

### Added

- `ReplayRail.latest_cursor()`, `MemoryEventStore.latest_cursor()` and
  `RedisStreamStore.latest_cursor()`.

## 0.2.7 - 2026-11-28

### Added

- Added tests for the WebSocket contract planned for the next fixes, marked as expected
  failures until the fixes land: close codes 4400 (invalid cursor or channel), 4410
  (expired cursor) and 1011 (store failure); delivery of events published between two
  live reads, which today resume from `$` and miss them; and `RedisStreamStore.read()`
  raising `ReplayWindowExpiredError` past retention, as `MemoryEventStore.read()` does.

## 0.2.6 - 2026-11-28

### Changed

- `replayrail.events` imports `collections.abc.Mapping` once instead of twice (once under
  a `MappingABC` alias). Behavior is unchanged.

## 0.2.5 - 2026-11-28

### Fixed

- `CHANGELOG.md` dates 0.2.0 with its PyPI release (2026-07-09) and restores the 0.1.2
  entry (2026-07-03), which the 0.2.0 release had replaced.
- The README no longer says the audit-context limitation applies "in v0.1", and its list
  of gate commands includes `twine check dist/*`.

## 0.2.4 - 2026-11-28

### Changed

- `Dockerfile.test` installs the pins from `constraints-dev.txt` in their own layer, before
  copying `pyproject.toml` and the sources. A version bump or a code change no longer
  reinstalls every dependency; only a change to `constraints-dev.txt` or the base image does.

## 0.2.3 - 2026-11-28

### Added

- Added the agent governance files: the updated `AGENTS.md`, its policy annexes in
  `AGENTS.d/policies/` (deploy, Git, and Linux, SSH and Docker access), and `CLAUDE.md`,
  which loads `AGENTS.md` for Claude Code.

## 0.2.2 - 2026-11-28

### Changed

- `RELEASE.md` now covers both remotes (Gitea `origin` and GitHub `github`) and their CI,
  annotated release tags, the dependency pins in `constraints-dev.txt`, and the 0.2.x
  versioning: each completed phase of work is released as the next patch version until
  0.3.0.

## 0.2.1 - 2026-11-27

### Added

- Added Gitea Actions CI that runs the Docker gate on the Gitea runners.
- Added `constraints-dev.txt` with the package versions the Docker gate passed with;
  `Dockerfile.test` installs with it, and the dev extras are pinned to exact versions.

### Changed

- **Breaking:** ReplayRail now requires Python 3.14 or later. Python 3.11, 3.12 and
  3.13 are no longer supported or tested.
- `datetime_from_wire()` passes the value straight to `datetime.fromisoformat()`,
  which accepts the `Z` suffix.
- The Compose Redis service used for development and CI now runs Redis 8.
- The code follows the default rule set of ruff 0.16 and later.

## 0.2.0 - 2026-07-09

### Added

- Added logical `event_id` to `NewEvent` and `ReplayEvent`.
- Added `ReplayRail.prepare_event()`.
- Added `ReplayRail.publish_event()`.
- Added stable event dict serialization helpers.
- Added optional Redis publish idempotency by `event_id`.
- Added optional MemoryEventStore idempotency by `event_id`.
- Added duplicate event errors.
- Added optional healthcheck support.
- Added docs for reliable publishing and app-owned outbox patterns.

### Changed

- WebSocket event payloads now include `event_id`.
- Redis events now persist `event_id`.
- Redis decoding falls back to stream id for old events without `event_id`.

### Notes

ReplayRail does not implement database transactions, SQLAlchemy integration,
outbox tables, migrations, or outbox workers. Applications that need reliable
database-to-ReplayRail publishing should implement an app-owned transactional
outbox.

## 0.1.2 - 2026-07-03

- Add a reproducible Docker test gate with Redis-backed verification.
- Add README contract tests for publish/replay and WebSocket recovery with `last_event_id`.
- Add FastAPI tests for `default_start_position="latest"` and `"earliest"`.
- Add shared stream cursor validation and consistent `InvalidCursorError` behavior.
- Add retained-history detection through `ReplayWindowExpiredError` where stores can determine that a cursor is older than retained events.
- Preserve and test audit context fields including `actor`, `metadata`, correlation IDs, and timestamps across memory and Redis stores.
- Add PyPI readiness checks with `twine check`.
- Add GitHub Actions CI and a manual/release PyPI publish workflow.

## 0.1.0 - 2026-06-29

- Implement initial ReplayRail package with core event models, configuration, errors, JSON serialization, memory and Redis stores, FastAPI WebSocket integration, example app, README, and tests.
