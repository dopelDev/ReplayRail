# Idempotency

## Why duplicates can happen

Applications that use an app-owned outbox usually retry publishing until an event is marked published. A crash, timeout, or network failure can leave the application unsure whether the store received the event.

Optional idempotency lets ReplayRail deduplicate publishes by logical `event_id`. The memory, Redis and PostgreSQL stores all offer it, with the same options.

## event_id vs stream id

`event_id` is the stable logical event identifier chosen before publishing.

`ReplayEvent.id` is the storage cursor that the store returns. Clients use it for replay with `last_event_id`.

## duplicate_policy="return_existing"

With `duplicate_policy="return_existing"`, publishing the same `event_id` with the same event content returns a `ReplayEvent` with the existing stream id.

No second entry is created.

```python
store = RedisStreamStore(redis_client, idempotency=True)
```

## duplicate_policy="raise"

With `duplicate_policy="raise"`, publishing the same `event_id` with the same event content raises `DuplicateEventError`.

```python
store = RedisStreamStore(
    redis_client,
    idempotency=True,
    duplicate_policy="raise",
)
```

## DuplicateEventConflictError

If the same `event_id` is reused for different event content, ReplayRail raises `DuplicateEventConflictError` for both duplicate policies.

The event fingerprint includes channel, type, payload, actor, metadata, and created_at. It does not include `event_id`, because `event_id` is the lookup key.

## How Long Deduplication Lasts

| Store | Window | After the window |
|---|---|---|
| Memory | As long as the store lives. It has no TTL. | There is no after. |
| Redis | `idempotency_ttl_seconds`, 86,400 by default: each `event_id` key expires then. `None` keeps the keys forever. | The same `event_id` publishes a new event, at a new position. |
| PostgreSQL | `idempotency_ttl_seconds`, 86,400 by default: each `event_id` row records when its window ends. `None` keeps the rows forever. | The same `event_id` publishes a new event, at a new position. |

- Redis deletes expired keys by itself.
- PostgreSQL deletes expired rows as it publishes, since 0.3.7. The store's first idempotent publish, and every 100th one after it, deletes up to 1,000 rows whose window has ended. It does so after the publish has committed, outside the channel's lock, with an index on `expires_at`. That is ten times what those publishes add, so the table keeps up with any steady rate and works off a backlog. A row still in its window is never deleted, nor is a row without expiry.
- The memory store keeps every `event_id` until the process ends, so its memory grows with the number of distinct `event_id`s it has published.

## Deduplication Compared With Retention

The window and the retention (`max_stream_length`) are independent, so either can end first:

- If the window outlasts the retained history, a duplicate returns the stream id of an event that may already be trimmed, so no client can replay from it.
- If the history outlasts the window, a retry that arrives after the window publishes a second event with the same `event_id`. Clients drop it by `event_id`.

Set `idempotency_ttl_seconds` to at least the longest time your outbox may keep retrying a publish. Use `idempotency_ttl_seconds=None` only when you intentionally want deduplication without expiry.

## Recommended use with app-owned outbox

For critical database workflows, prepare the event before committing your application transaction, store it in your app-owned outbox, and publish it later with `publish_event()`.

Idempotency is a retry aid for the publish step. It is not a database transaction manager and does not replace an application-owned transactional outbox.
