# Design: Cursor Scope And Interpretation

Status: approved on 2026-11-28. The maintainer chose the proposal of each of the three decisions below. Phase B2 implemented the codec and the deprecation in 0.3.10, and phase B3 the cursors outside the history in 0.3.11. This is phase B1 of `ROADMAP.md` (step 8), for RR-CUR-04 and RR-CUR-05 of the cursor review (`docs/ReplayRail_cursor_contract_and_backend_recommendations.md`). Phase B2 (0.3.10) and phase B3 (0.3.11) implement it. It builds on `docs/design/cursor-contract.md`.

## Goals

- Wherever a store can tell that a cursor does not belong to a channel's current history, tell the client to resynchronize instead of skipping events without a word (RR-CUR-04).
- Let each store interpret its own positions. Then the core, the WebSocket adapter and the fanout stop parsing `<milliseconds>-<sequence>` before the NATS JetStream and Kafka/Redpanda backends of steps 9 and 10 arrive (RR-CUR-05).
- Keep every cursor that clients hold today working: the format of `event.id` does not change.

## Decision 1: Native Cursors, Interpreted By The Store

Two ways were weighed (section 6.1 of the review):

- Native cursors: each store keeps its own position format, and clients treat it as an opaque string, as they already must. Only the store parses it. The memory, Redis and PostgreSQL stores keep `<milliseconds>-<sequence>`.
- A versioned token, such as `v1:<channel>:<generation>:<position>`. It would let a store reject a cursor from another channel or from an earlier generation of the history. It would also change every `event.id` that clients and applications see, need a policy for the cursors written before it, and bring a generation to store and maintain in each backend.

Proposal: native cursors.

- They keep today's cursors valid, and phase B3 is a patch release.
- The checks of Decision 2 catch most of the cases that a token would catch, without any change in format.
- A versioned token can still come later, when a backend needs one, for example a Kafka channel spread over several partitions. Native cursors would then stay valid as its first version.

What native cursors cannot catch stays documented: see Limits That Stay.

## Decision 2: Cursors Outside The History

A position cursor is outside the channel's current history in either of these cases:

1. It is ahead of the channel's newest position, as `latest_cursor()` returns it, which is `0-0` when the channel has no events.
2. The channel has no event left, but the store remembers a last position beyond the cursor. Events after the cursor existed, and they are gone. Of today's stores, only PostgreSQL remembers it, in the channel's row.

`0-0`, `None` and `$` are never outside the history.

These two rules catch:

| Case | Today | With the rules |
|---|---|---|
| A made-up cursor, or one from a channel with larger positions | Every event before that position is skipped, without an error. | Detected (rule 1). |
| A history deleted outside ReplayRail: Redis `DEL` or `XTRIM` to zero, PostgreSQL `TRUNCATE` | No error. | Detected: rule 1 for Redis, rule 2 for PostgreSQL. |
| A history recreated under the same name | Positions come from the clock, so an old cursor is older than every new event and already expires (4410). While the new history is still empty, no error. | Detected throughout: expiry, or rule 1 while empty. |
| A history rewound by a restore from a backup, or by a Redis failover that lost writes | No error. | Detected while the client's cursor is still ahead of the restored history. Once newer events pass it, it is not detected (see Limits That Stay). |

Where it is checked:

- `replay()` checks when its batch comes back empty. A batch with events already proves that the cursor is behind the newest event. One more lookup per empty replay is the only cost, and empty replays happen about once per client connection.
- `read()` does not check. The adapter only reads after positions that the store itself returned, whether the newest position or the last event sent. The client's cursor always goes through `replay()` first, in the initial replay of every subscription.
- Each store makes the empty batch and the newest position agree:
  - in PostgreSQL, both are read under the snapshot of the retention check;
  - in Redis, the newest position is read after the batch, so a publish in between can only make the cursor look valid, never invalid;
  - the memory store awaits nothing in between.

Proposal for the response:

- A new `CursorOutsideHistoryError`, a subclass of `ReplayWindowExpiredError`, so that code that already handles expiry also handles it.
- The adapter closes with 4410 and the new reason `cursor_outside_history`. A client already treats 4410 as "resynchronize", which is what it has to do here.

## Decision 3: `latest_cursor()` Becomes Required

The live start, the fanout loop and the rules above all need the newest position. A store without `latest_cursor()` gets `$`, which can miss events (`docs/design/cursor-contract.md`).

Proposal:

- In 0.3.10, a `ReplayRail` built on a store without `latest_cursor()` emits a `DeprecationWarning`, and keeps today's behavior.
- In 0.4.0 the method becomes required.

Phase B2 is a patch release, so it should not break a custom store that works today.

## Store-Side Interpretation (Phase B2)

A new module, `replayrail.cursors`:

```python
class CursorCodec(Protocol):
    def validate(self, channel: str, cursor: str) -> None:
        """Raise InvalidCursorError if the store cannot use this cursor in the channel."""

    def compare(self, channel: str, left: str, right: str) -> int:
        """-1, 0 or 1, for two positions of the same channel."""
```

- `MS_SEQ` is the codec of today's stores. It holds the rules of "Valid Cursors" in `docs/design/cursor-contract.md`. The PostgreSQL store adds the `bigint` range to it.
- A store exposes its codec as `cursor_codec`. A store without one gets `MS_SEQ`, so custom stores keep working.
- `ReplayRail.replay()` and `read()` validate cursors with the store's codec instead of `validate_stream_cursor()`. The adapter compares positions with it, instead of `stream_id_gt()` and `stream_id_lt()`:
  - the gap replay, and the queued events that it skips (`_follow_channel`);
  - the replay flag of `delivered` (`_Start.is_replay`);
  - where `replay_complete` goes (`_ReplayCompletion`).
- `compare()` is only meaningful within one channel, and no code compares positions of different channels.
- `0-0` and `$` stay sentinels of the protocol, which every store accepts and translates: `0-0` is the start of the retained history, and `$` is a live start. Clients send them today, so they keep working (section 6.3 of the review).
- `parse_stream_id()`, `validate_stream_cursor()`, `stream_id_gt()` and `stream_id_lt()` stay in `replayrail.events` for code that uses them, as the helpers behind `MS_SEQ`.

## Limits That Stay

Native cursors carry neither the channel nor a generation of the history, so these cases remain undetected and documented:

- A cursor from another channel that falls inside this channel's range of positions.
- A history rewound by a restore or a failover, once events published after it have passed the client's cursor. The events between the restore point and the cursor are gone, but the client gets no signal. To make every client resynchronize after a restore, start on a new `stream_prefix` or `table_prefix`. Every old cursor is then ahead of an empty history (rule 1). An operator call that rejects every cursor before a given position is an idea for later; it would need no change in format.
- Continuity lost during a subscription, for example a history deleted while a client follows it live, is not detected until the client reconnects.

## Compatibility

- The format of cursors does not change, and today's cursors stay valid.
- A cursor outside the history raises `CursorOutsideHistoryError` from `replay()`, where today it returns nothing. Code that catches `ReplayWindowExpiredError` catches it too.
- Code 4410 gets a second reason, `cursor_outside_history`. Clients that look only at the code need no change.
- Custom stores keep working: without `cursor_codec` they get `MS_SEQ`, and without `latest_cursor()` they get a `DeprecationWarning` until 0.4.0.

## Tests To Write

- B2:
  - The shared suite passes on the three stores with the codec.
  - Cursors written before 0.3.10 keep working.
  - A test store whose positions are plain integers, with its own codec, works through the adapter: replay, fanout, `replay_complete` and the replay flag. That shows the core no longer parses `<milliseconds>-<sequence>`.
  - The `DeprecationWarning` for a store without `latest_cursor()`.
- B3:
  - A cursor ahead of the newest event closes with 4410 `cursor_outside_history` in the three stores. This turns around the limit test of 0.3.6.
  - Deleted histories: Redis `DEL` and `XTRIM` to zero, PostgreSQL `TRUNCATE`. This turns around the deleted-history test of 0.3.4.
  - A recreated history, both while it is empty and once it has new events.
  - Mutations for each rule.
  - The limits that stay, each pinned by a test that names it.

## Implementation Steps

1. B2 (0.3.10): `replayrail.cursors`, the store attribute, the core and the adapter on the codec, and the deprecation of a missing `latest_cursor()`.
2. B3 (0.3.11): the two rules in `replay()` of each store, the new error and close reason, the tests, and the README and protocol documentation.
