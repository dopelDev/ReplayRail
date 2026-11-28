# Roadmap

These are ReplayRail's planned features. They come from the list the original action plan deferred until after v0.2.0 (`ACTION_PLAN_ReplayRail.md`, "Deferred until after v0.2.0").

None of them is designed yet. Each step starts with a short design, reviewed before any code is written. Each finished step ships as the next patch version until 0.3.0; see "Versioning" in `RELEASE.md`.

Priorities are still open. The order below is a suggestion, and any item can be dropped before it is designed.

## 1. WebSocket Protocol

- Control messages, such as `replay_complete` after the initial replay, and a message before a close that explains its code.
- An authorization hook that decides whether a client may subscribe to a channel before the connection is accepted.
- Control messages must never be mistaken for events, whose `type` is free text. They are opt-in, so existing clients keep working.

## 2. Observability

- Hooks for publishing, replay, delivery, errors and subscriber lag.
- After the hooks, exporters as optional extras, and dashboards last.
- This step comes before fanout because it provides the measurements for it.

## 3. Per-Channel Fanout

- One read loop per channel and process instead of one per WebSocket, with a queue per subscriber and a policy for slow clients.
- It removes the known limitation described in the README.

## 4. Advanced Delivery

- Client acknowledgements, delivery tracking, retries, a dead-letter stream and helpers for Redis consumer groups.
- Today each client keeps its own cursor. With these features the server would track every delivery. Whether ReplayRail should take on that role is decided before any design.

## 5. More Backends

- NATS JetStream, a PostgreSQL event table and Kafka or Redpanda, each as an optional extra.
- They first need a contract test suite that every store runs. Today the memory and Redis stores have similar but separate tests.

## 6. Frontend Client

- A package that stores `last_event_id`, reconnects, drops duplicates by `event_id`, and understands the close codes and control messages.
- It comes last because it depends on the protocol from steps 1 and 4 being stable.
