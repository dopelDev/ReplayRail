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

No new features until phases A1 and A2 (P0) are done. Each phase below ships as the next patch version; the versions shown assume that no other phase comes before them.

### 5. Testing The Built Package

Done in 0.3.2.

- Both CIs, Gitea and GitHub, run the test suite against the built wheel, installed in a temporary virtual environment, instead of against `src/`.
- Each check of the gate (`scripts/gate.sh`) is its own CI step.
- `actions/checkout` and `actions/setup-python` move to v7, which runs on Node.js 24. The Gitea runner runs checkout v7 too, as its 0.3.2 run showed.

### 6. Cursor Consistency (P0)

| Phase | Version | Work | Done when |
|---|---|---|---|
| A1 | 0.3.3 (done) | RR-CUR-01: a deterministic test that trims the history between PostgreSQL's retention check and its batch read, then both queries under one snapshot. | The batch comes back complete, or with an explicit error. |
| A2 | 0.3.4 (done) | RR-CUR-02: the same test for Redis `replay()`, which the fanout catch-up also uses, then the batch read before the retention check, as in `read()`. Also partial and empty batches, a fully deleted history, and a trim during a catch-up. | No event is dropped silently within the contract. |
| A3 | 0.3.5 (done) | RR-CUR-03, design: `docs/design/cursor-contract.md`. It covers the order per channel, the scope of a cursor, the `0-0` and `$` sentinels, the cut-off that `latest_cursor()` returns, the handoff from replay to live, and 4410 and 4429. | The design is approved. |
| A4 | 0.3.6 (done) | RR-CUR-03, tests and fixes, from "Tests In A4" and "Changes In A4" in `docs/design/cursor-contract.md`. Only valid cursors are accepted, and any other closes with 4400 in every store. `ReplayRailConfig` rejects a `max_stream_length` below the read limits. The memory store's positions never go back with the clock. A PostgreSQL read that waits on a pool of one connection raises `StoreError` instead of waiting forever. The README gets the client rules and a safe way to resynchronize after 4410. | Every store passes, or its limit is documented. |

### 7. Store Maintenance And Documentation

| Phase | Version | Work | Done when |
|---|---|---|---|
| A5 | 0.3.7 (done) | RR-IDEM-01: PostgreSQL skips expired `{prefix}_event_ids` rows but never deletes them. Add a cleanup policy, with an index on `expires_at` and deletes in batches, and document how long deduplication lasts compared with retention. | Expiry and cleanup are tested, and a duplicate within the window is still detected. |
| A6 | 0.3.8 (done) | RR-DOC-01: the package description still says "powered by Redis Streams". Describe every backend, with its limits, in the metadata and the README. | The metadata and the README match the backends. |

## Then: A Backend-Neutral Cursor Contract

### 8. Cursor Scope And Abstraction (P1)

| Phase | Version | Work | Done when |
|---|---|---|---|
| B1 | 0.3.9 (done) | Design for RR-CUR-04 and RR-CUR-05, in `docs/design/cursor-scope.md`: what a cursor belongs to (the channel, the storage and the generation of its history), cursors ahead of the newest event, recovery after a reset or after a history deleted outside ReplayRail (which no store detects today), and a native cursor per store versus a versioned token. Clients treat cursors as opaque strings. | The design is approved before the public API changes. |
| B2 | 0.3.10 (done) | A cursor codec per store (`validate`, `compare`), so that the core and the fanout stop using the Redis-shaped `stream_id_*` functions. A store without `latest_cursor()` gets a `DeprecationWarning`, and the method becomes required in 0.4.0. | The shared suite passes, and existing `ms-seq` cursors keep working. |
| B3 | 0.3.11 (done) | A cursor outside the channel's current history closes with 4410 `cursor_outside_history`: one ahead of the newest event, or one into a deleted history. The cases that native cursors cannot detect are documented and pinned by tests, along with compatibility tests from sections 6.3 and 8.1 of the review. | A verifiable migration, or an explicit resynchronization. |

## After That: New Backends

Each one is an optional extra on the shared contract suite, and starts only after step 8. Each phase ships as the next patch version.

### 9. NATS JetStream

| Phase | Work |
|---|---|
| C1 | Design: a stable mapping from channel to subject and stream, the stream sequence as the cursor (never a consumer sequence), `LimitsPolicy` retention, and what `Nats-Msg-Id` covers compared with ReplayRail's idempotency fingerprint. |
| C2 | Implementation on the shared suite, plus interleaved subjects, filtered retention and a recreated stream (section 8.2 of the review). |
| C3 | The `nats` extra and its documentation. |

### 10. Kafka / Redpanda

| Phase | Work |
|---|---|
| D1 | Design: one stable partition per channel, last processed offset versus next offset, `read_committed` up to the last stable offset, the log start offset, and no compaction. |
| D2 | Implementation on the shared suite, plus aborted records, gaps from filtering, a partition change and a recreated topic (section 8.2 of the review). No composite cursors until a channel needs more than one partition. |
| D3 | The `kafka` extra and its documentation. |

## Later

- Metrics exporters as optional extras, and dashboards, built on the observability hooks.
- A frontend client: a package that stores `last_event_id`, reconnects, drops duplicates by `event_id`, and understands the close codes and control messages. It depends on the protocol from step 1 being stable.
- RR-PERF-01: reproducible benchmarks of one busy channel against many channels in PostgreSQL, and of fanout per process, without trading correctness for speed.
- RR-TX-01, an idea to evaluate: publishing inside the application's PostgreSQL transaction, so that the events table replaces the outbox. See "Future Idea" in `docs/design/postgresql.md`.

## Out Of Scope

- Advanced delivery: client acknowledgements, delivery tracking, retries, a dead-letter stream and helpers for Redis consumer groups. ReplayRail keeps the model in which each client holds its own cursor. Applications that need server-side delivery tracking can build it on the cursor and `event_id`.
- Event sourcing, and a transactional outbox inside the library. The outbox stays in the application; see `docs/reliable-publishing.md`.
