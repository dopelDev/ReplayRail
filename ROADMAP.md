# Roadmap

These are ReplayRail's planned features. They come from the list the original action plan deferred until after v0.2.0 (`ACTION_PLAN_ReplayRail.md`, "Deferred until after v0.2.0").

Each step starts with a short design in `docs/design/`, reviewed before any code is written. Until 0.3.0, every finished step ships as the next patch version; see "Versioning" in `RELEASE.md`.

Priorities were set on 2026-11-28.

## Before 0.3.0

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

## After 0.3.0

- Metrics exporters as optional extras, and dashboards, built on the observability hooks.
- NATS JetStream and Kafka or Redpanda backends, each as an optional extra, on the same contract test suite.
- A frontend client: a package that stores `last_event_id`, reconnects, drops duplicates by `event_id`, and understands the close codes and control messages. It depends on the protocol from step 1 being stable.
- An idea to evaluate: publishing inside the application's PostgreSQL transaction, so that the events table replaces the outbox. See "Future Idea" in `docs/design/postgresql.md`.

## Out Of Scope

- Advanced delivery: client acknowledgements, delivery tracking, retries, a dead-letter stream and helpers for Redis consumer groups. ReplayRail keeps the model in which each client holds its own cursor. Applications that need server-side delivery tracking can build it on the cursor and `event_id`.
