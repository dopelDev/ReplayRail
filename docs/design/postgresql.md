# Design: PostgreSQL Store

Status: approved on 2026-11-28 and implemented: the contract test suite in 0.2.30, the store in 0.2.31. This is step 4 of `ROADMAP.md`.

## Goals

- A store for applications that already run PostgreSQL and do not want to add Redis for ReplayRail.
- The same contract as the memory and Redis stores, checked by a test suite that every store runs.

## Scope

- `PostgresEventStore` does what `RedisStreamStore` does: it keeps each channel as an ordered log with cursors, replays after a cursor, waits for new events and applies retention.
- It writes in its own short transactions, on connections from a pool that the application passes in. Publishing is still a write separate from the application's own data. Applications that need both to be written together keep their transactional outbox, as with Redis (`docs/reliable-publishing.md`).
- Publishing inside the application's transaction is an idea for later; see "Future Idea" below.

## Installation And API

- `pip install replayrail[postgres]` installs asyncpg (`asyncpg>=0.32`). asyncpg 0.32.0, Apache-2.0, publishes Python 3.14 wheels (PyPI, accessed 2026-11-28).
- `PostgresEventStore(pool, *, table_prefix="replayrail", idempotency=False, idempotency_ttl_seconds=86_400, duplicate_policy="return_existing")` lives in `replayrail.stores.postgres`. The pool is an `asyncpg.Pool` that belongs to the application.
- The idempotency options mean the same as in `RedisStreamStore`.
- `table_prefix` must be a lowercase SQL identifier (`[a-z_][a-z0-9_]*`, at most 40 characters), because table names cannot be passed as query parameters. It is not called `stream_prefix`, so `ReplayRailConfig.stream_prefix` never overwrites it.
- `close()` releases the store's listening connection and leaves the pool open, because the application may use the pool for other work. `RedisStreamStore.close()`, by contrast, closes its client.
- Once closed, the store raises `StoreError` for every operation, as the memory store does.

## Tables

`await store.create_tables()` creates the tables if they do not exist. `store.schema_sql()` returns the same SQL, and the README prints it for the default prefix, for applications that apply it with their own migrations.

- `{prefix}_events`: one row per event, with `channel`, `ms`, `seq`, `event_id`, `type`, `payload`, `actor`, `metadata` (JSONB) and `created_at`. The primary key is `(channel, ms, seq)`, so reads after a cursor use the index.
- `{prefix}_channels`: one row per channel, with its newest ID (`last_ms`, `last_seq`) and the number of events it retains. This row is the channel's lock.
- `{prefix}_event_ids`: with idempotency on, one row per `event_id`, with its stream ID, a fingerprint of its content and its expiry. Since 0.3.7 it has a partial index on `expires_at` for the cleanup below.

## Publishing

Each publish is one transaction:

1. Lock the channel's row and take the next ID, in the `ms-seq` format that Redis uses: the database server's time in milliseconds with sequence 0, or the previous ID with the sequence plus one when the clock has not moved forward. IDs keep growing even if the clock goes back, and every application process shares the one clock.
2. Insert the event and, with idempotency on, its `event_id` row.
3. Apply retention (below).
4. Send `NOTIFY` with the channel name.
5. Commit.

The row lock lasts until the commit. Publishes to one channel therefore run one at a time, in the order of their IDs, and a reader never sees ID 11 before ID 10. Different channels publish in parallel. A rollback undoes the ID together with the event, so there are no gaps.

Idempotency follows the memory and Redis stores. A duplicate `event_id` with the same content returns the stored event, or raises `DuplicateEventError` with `duplicate_policy="raise"`; different content raises `DuplicateEventConflictError`. Two concurrent publishes of one `event_id` store it once: a transaction-scoped advisory lock on the `event_id` makes the second one wait for the first, and then find it.

Since 0.3.7, the store deletes `event_id` rows whose window has ended (RR-IDEM-01 in the cursor review):

- The store's first idempotent publish, and every 100th one after it, deletes up to 1,000 expired rows, oldest first. That is ten times what those publishes add.
- The delete runs after the publish has committed, outside the channel's lock. A failure leaves the rows for a later cleanup and never fails the publish.
- `FOR UPDATE SKIP LOCKED` lets concurrent publishes delete different rows without waiting for each other.
- A row still in its window, or without expiry, is never deleted.
- On PostgreSQL 19 in the gate's container, this added about 10 µs to the median idempotent publish (about 680 µs). Deleting a row on each publish instead added about 195 µs.

## Retention

- With `maxlen`, a publish deletes the channel's oldest events beyond `maxlen`. With `approximate=True` (the default of `ReplayRailConfig.trim_approximate`), it waits until the excess reaches 10% of `maxlen`, so most publishes delete nothing. Like Redis, it never keeps fewer than `maxlen` events.
- A cursor older than the oldest retained event raises `ReplayWindowExpiredError`. This is the rule the other stores use, including the conservative case that the README describes. `replay()` and `read()` check it on every call, with one indexed query. Since 0.3.3 the check and the batch read run in one short `REPEATABLE READ`, read-only transaction, so a trim that commits between them cannot drop events from the batch (RR-CUR-01 in the cursor review). No transaction stays open while a read waits for a notification.

## Waiting For Events

`read()` gives `block_ms` the meaning documented in `EventStore.read()`: `None` returns at once, `0` waits until an event arrives, and a positive value waits at most that many milliseconds.

- The store keeps one connection from the pool listening to a single notification channel, `{prefix}_events`. It opens that connection on the first read that waits, so the pool needs at least two connections. Since 0.3.6, a read that waits on a pool of fewer than two connections raises `StoreError` instead of waiting forever.
- PostgreSQL delivers a notification only when its transaction commits, and in commit order [1]. A notification only wakes the reads waiting on its channel, which then query after their cursor. A lost notification can delay an event until the wait times out, but never lose it.
- A read registers to be woken before it queries, so an event committed between the query and the wait still wakes it.
- If the listening connection fails, the store opens a new one and wakes every waiting read, so that reads waiting without a timeout query again.
- The payload is the channel name. A channel name of 8000 bytes or more does not fit in a payload [1], so its notifications carry no payload and wake every waiting read.
- With fanout, each process has one waiting read per channel.

[1] https://www.postgresql.org/docs/current/sql-notify.html, accessed 2026-11-28.

## Other Methods

- `latest_cursor()` reads the channel's row: its newest ID, or `0-0` for a channel without events.
- `replay(after="$")` returns nothing, and `read(after="$")` reads after the newest ID at the time of the call, like the other stores.
- `healthcheck()` runs `SELECT 1`.
- Driver and connection errors are raised as `StoreError`, with the operation and the channel, like in the Redis store.

## Contract Test Suite

- `tests/test_store_contract.py` runs the same tests against every store: the memory store always, Redis with `REDIS_URL`, and PostgreSQL with `POSTGRES_URL`.
- It covers the `EventStore` protocol:
  - publish and replay order;
  - cursors after an ID and `$`, and limits;
  - the meaning of `block_ms` in `read()`;
  - `latest_cursor()`;
  - retention and `ReplayWindowExpiredError`;
  - audit fields and `event_id`;
  - idempotency;
  - the healthcheck, and closing the store while a read waits.
- The shared behaviors move into the suite. Tests of store-specific details stay in each store's test file.
- What a store does once `close()` has returned is store-specific. The memory store raises `StoreError`, while the Redis store keeps working because redis-py reconnects (checked with redis-py 8.2.0 on 2026-11-28).

## Gate And CI

- `docker-compose.yml` gets a `postgres` service with the official `postgres:19` image, and the test service gets `POSTGRES_URL`.
  - Its data lives in a tmpfs, so a run leaves no volume behind.
  - It publishes no port and trusts the connections on the Compose network.
  - The test service waits for its healthcheck.
- That image is one more Docker Hub pull for local gates and for every CI run on both remotes, so AGENTS.md lists it with the other rate-limited images.
- `constraints-dev.txt` gains asyncpg. Changing that file rebuilds the cached dependency layer once, at about 70 PyPI requests, so it waits for the user's approval, as in phase 3.3.

## Costs And Limits

- A channel accepts one publish at a time, so its write throughput depends on the commit latency. Spreading events over more channels raises the total.
- A publish waits for its commit to reach disk, so it is slower than a Redis publish.
- The listening connection stays reserved while the store waits for events.
- JSONB cannot hold the NUL character (`\u0000`). An event that contains it fails to publish with `StoreError`, and the failed publish leaves no gap.

## Compatibility

The change is additive: a new optional extra and a new store. Nothing changes for memory and Redis users.

## Future Idea: Publishing Inside The Application's Transaction

If the events table lived in the application's database and `publish()` could take the application's connection, the event and the business change would commit together. The events table would then replace the outbox. It is not part of this step:

- The channel lock would last for the whole application transaction, so every transaction that publishes to a channel would wait for the others.
- It would tie ReplayRail to the application's transactions, while the README says that ReplayRail "is not a database transaction manager".

It is listed in `ROADMAP.md` as an idea to evaluate after 0.3.0.

## Tests To Write

- The contract suite, on all three stores.
- Specific to PostgreSQL:
  - concurrent publishes to one channel get increasing IDs, and a reader never skips one;
  - a publish that fails leaves no gap;
  - approximate trimming waits until the excess reaches a tenth of `maxlen`;
  - concurrent publishes of one `event_id` store it once;
  - a read waiting without a timeout wakes on `NOTIFY`, and again after its listening connection drops;
  - `create_tables()` can run twice, and `schema_sql()` matches what it runs;
  - `close()` leaves the pool usable;
  - an invalid `table_prefix` is rejected.
- A WebSocket session over the PostgreSQL store, with fanout on: publish, replay and live delivery.

## Implementation Steps

1. The contract test suite over the memory and Redis stores (0.2.30).
2. `PostgresEventStore`, the `postgres` extra, the Compose service, CI and the README documentation, with the suite running on it (0.2.31).
