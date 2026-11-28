# Roadmap

These are ReplayRail's planned features. Steps 1 to 4 came from the list the original action plan deferred until after v0.2.0 (`ACTION_PLAN_ReplayRail.md`, "Deferred until after v0.2.0"). The steps after 0.3.0 follow the cursor review in `docs/ReplayRail_cursor_contract_and_backend_recommendations.md` (2026-11-28); the RR-… IDs below are its findings.

Each step starts with a short design in `docs/design/`, reviewed before any code is written. See "Versioning" in `RELEASE.md` for how finished steps are released.

Priorities were set on 2026-11-28.

## Before 0.3.0

All four steps are done, and 0.3.0 was published on PyPI on 2026-11-28.

### 1. WebSocket Protocol

Done in 0.2.21 and 0.2.22. Design: `docs/design/websocket-protocol.md`.

- Control messages, such as `replay_complete` after the initial replay, and a message before a close that explains its code.
- An authorization hook that decides whether a client may subscribe to a channel before the connection is accepted.
- Control messages must never be mistaken for events, whose `type` is free text. They are opt-in, so existing clients keep working.

### 2. Observability Hooks

Done in 0.2.24 and 0.2.25. Design: `docs/design/observability.md`.

- Hooks for publishing, replay, delivery, errors and subscriber lag.
- This step comes before fanout because it provides the measurements for it.

### 3. Per-Channel Fanout

Done in 0.2.28. Design: `docs/design/fanout.md`.

- One read loop per channel and process instead of one per WebSocket, with a queue per subscriber and a policy for slow clients.
- It removes the known limitation described in the README.

### 4. PostgreSQL Backend

Done in 0.2.30 and 0.2.31. Design: `docs/design/postgresql.md`.

- An event-table store as an optional extra, for applications that already run PostgreSQL and want a single store.
- First, a contract test suite that every store runs: done in 0.2.30, in `tests/test_store_contract.py`.

## Next: Consolidating 0.3.x

No new features until the cursor issues of step 6 are closed.

### 5. Testing The Built Package

Done in 0.3.2.

- Both CIs, Gitea and GitHub, run the test suite against the built wheel, installed in a temporary virtual environment, instead of against `src/`.
- Each check of the gate (`scripts/gate.sh`) is its own CI step.
- `actions/checkout` and `actions/setup-python` move to v7, which runs on Node.js 24. If the Gitea runner cannot run checkout v7, Gitea goes back to v4.

### 6. Cursor Consistency (P0)

- RR-CUR-01: in PostgreSQL, the retention check and the batch read are separate statements, each with its own snapshot, so a trim between them can drop events without an error. Reproduce it with a deterministic test, then make the check and the read consistent.
- RR-CUR-02: Redis `replay()`, which the fanout catch-up also uses, checks retention before `XRANGE` and has the same gap. Also cover partial and empty batches, and trimming during a catch-up.
- RR-CUR-03: a written cursor contract, with shared tests for the common guarantees (section 8 of the review). It covers the order per channel, the scope of a cursor, the `0-0` and `$` sentinels, the cut-off that `latest_cursor()` returns, and the handoff from replay to live.

### 7. Store Maintenance And Documentation

- RR-IDEM-01: PostgreSQL skips expired `{prefix}_event_ids` rows but never deletes them. Add a cleanup policy with tests, and document how long deduplication lasts compared with retention.
- RR-DOC-01: the package description still says "powered by Redis Streams". Describe every backend, with its limits, in the metadata and the README.

## Then: A Backend-Neutral Cursor Contract

### 8. Cursor Scope And Abstraction (P1)

- RR-CUR-04: decide what a cursor belongs to (the channel, the storage, and the generation of its history), what happens to a cursor ahead of the newest event, and how recovery works after a reset. Otherwise, document the limits of today's `ms-seq` cursors.
- RR-CUR-05: move cursor validation and comparison out of the Redis-shaped core functions (`stream_id_*`). Each store interprets its own positions, clients treat cursors as opaque strings, and existing cursors keep working.
- A design document is approved before the public API changes.

## After That: New Backends

Each one is an optional extra on the shared contract suite, and starts only after step 8.

### 9. NATS JetStream

- The JetStream stream sequence as the cursor, never a consumer sequence.
- A stable mapping from channel to subject and stream, retention that suits independent readers, and declared limits for deduplication.

### 10. Kafka / Redpanda

- One stable partition per channel, and offsets read with `read_committed` up to the last stable offset.
- No composite cursors until a channel needs more than one partition.

## Later

- Metrics exporters as optional extras, and dashboards, built on the observability hooks.
- A frontend client: a package that stores `last_event_id`, reconnects, drops duplicates by `event_id`, and understands the close codes and control messages. It depends on the protocol from step 1 being stable.
- RR-PERF-01: reproducible benchmarks of one busy channel against many channels in PostgreSQL, and of fanout per process, without trading correctness for speed.
- RR-TX-01, an idea to evaluate: publishing inside the application's PostgreSQL transaction, so that the events table replaces the outbox. See "Future Idea" in `docs/design/postgresql.md`.

## Out Of Scope

- Advanced delivery: client acknowledgements, delivery tracking, retries, a dead-letter stream and helpers for Redis consumer groups. ReplayRail keeps the model in which each client holds its own cursor. Applications that need server-side delivery tracking can build it on the cursor and `event_id`.
- Event sourcing, and a transactional outbox inside the library. The outbox stays in the application; see `docs/reliable-publishing.md`.
