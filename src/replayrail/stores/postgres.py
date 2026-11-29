"""An event store on PostgreSQL, through an asyncpg pool. See docs/design/postgresql.md."""

from __future__ import annotations

import asyncio
import re
from collections.abc import Mapping
from contextlib import suppress
from typing import Any

from replayrail.cursors import ChannelCursors, CursorCodec, MsSeqCodec
from replayrail.errors import (
    CursorOutsideHistoryError,
    DuplicateEventConflictError,
    DuplicateEventError,
    ReplayRailError,
    ReplayWindowExpiredError,
    StoreError,
)
from replayrail.events import (
    NewEvent,
    ReplayEvent,
    event_fingerprint,
    parse_stream_id,
)
from replayrail.serializers import JsonSerializer

_TABLE_PREFIX_RE = re.compile(r"[a-z_][a-z0-9_]{0,39}")
# In the default configuration, a NOTIFY payload must be shorter than 8000 bytes.
_MAX_NOTIFY_PAYLOAD_BYTES = 7999
# Both parts of a position are stored in bigint columns, so each is at most 2**63 - 1.
_CURSOR_CODEC = MsSeqCodec(max_part=2**63 - 1)

# The SQL below names its tables {events}, {channels} and {event_ids}. The store fills
# them in from table_prefix, which is checked to be a plain identifier, because table
# names cannot be query parameters.
_SCHEMA = """\
CREATE TABLE IF NOT EXISTS {events} (
    channel text NOT NULL,
    ms bigint NOT NULL,
    seq bigint NOT NULL,
    event_id text NOT NULL,
    type text NOT NULL,
    payload jsonb NOT NULL,
    actor jsonb,
    metadata jsonb NOT NULL,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (channel, ms, seq)
);
CREATE TABLE IF NOT EXISTS {channels} (
    channel text PRIMARY KEY,
    last_ms bigint NOT NULL,
    last_seq bigint NOT NULL,
    length bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS {event_ids} (
    event_id text PRIMARY KEY,
    channel text NOT NULL,
    ms bigint NOT NULL,
    seq bigint NOT NULL,
    fingerprint text NOT NULL,
    expires_at timestamptz
);
CREATE INDEX IF NOT EXISTS {event_ids}_expires_at
    ON {event_ids} (expires_at) WHERE expires_at IS NOT NULL;
"""

# Locks the channel's row until the commit and takes its next ID: the database clock in
# milliseconds with sequence 0, or the previous ID with the next sequence when the clock
# has not moved forward.
_NEXT_ID = """\
INSERT INTO {channels} AS c (channel, last_ms, last_seq, length)
VALUES ($1, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint, 0, 1)
ON CONFLICT (channel) DO UPDATE SET
    last_ms = GREATEST(EXCLUDED.last_ms, c.last_ms),
    last_seq = CASE WHEN EXCLUDED.last_ms > c.last_ms THEN 0 ELSE c.last_seq + 1 END,
    length = c.length + 1
RETURNING last_ms, last_seq, length"""

_INSERT_EVENT = """\
INSERT INTO {events} (channel, ms, seq, event_id, type, payload, actor, metadata, created_at)
VALUES ($1, $2, $3, $4, $5, $6::jsonb, $7::jsonb, $8::jsonb, $9)"""

_TRIM = """\
WITH oldest AS (
    SELECT ms, seq FROM {events} WHERE channel = $1 ORDER BY ms, seq LIMIT $2
)
DELETE FROM {events} AS e USING oldest
WHERE e.channel = $1 AND e.ms = oldest.ms AND e.seq = oldest.seq"""

_SHRINK = "UPDATE {channels} SET length = length - $2 WHERE channel = $1"

# Two publishes of one event_id wait for each other, so the second one finds the first.
_LOCK_EVENT_ID = "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))"

_FIND_EVENT_ID = """\
SELECT ms, seq, fingerprint FROM {event_ids}
WHERE event_id = $1 AND (expires_at IS NULL OR expires_at > now())"""

_SAVE_EVENT_ID = """\
INSERT INTO {event_ids} (event_id, channel, ms, seq, fingerprint, expires_at)
VALUES (
    $1, $2, $3, $4, $5,
    CASE WHEN $6::integer IS NULL THEN NULL ELSE now() + make_interval(secs => $6::integer) END
)
ON CONFLICT (event_id) DO UPDATE SET
    channel = EXCLUDED.channel,
    ms = EXCLUDED.ms,
    seq = EXCLUDED.seq,
    fingerprint = EXCLUDED.fingerprint,
    expires_at = EXCLUDED.expires_at"""

# Deletes up to $1 event_ids rows whose deduplication window has ended, oldest first. SKIP
# LOCKED lets concurrent publishes delete different rows instead of waiting for each other.
_DELETE_EXPIRED_EVENT_IDS = """\
DELETE FROM {event_ids} WHERE event_id IN (
    SELECT event_id FROM {event_ids}
    WHERE expires_at <= now()
    ORDER BY expires_at
    LIMIT $1
    FOR UPDATE SKIP LOCKED
)"""
# The store's first idempotent publish deletes expired event_ids rows, and so does every
# 100th one after it: up to 1000 rows each time, ten times what those publishes add, so the
# cleanup keeps up with any steady rate and works off a backlog.
_EXPIRED_EVENT_IDS_INTERVAL = 100
_EXPIRED_EVENT_IDS_BATCH = 1000

_NOTIFY = "SELECT pg_notify($1, $2)"

_OLDEST = "SELECT ms, seq FROM {events} WHERE channel = $1 ORDER BY ms, seq LIMIT 1"

_EVENTS_AFTER = """\
SELECT ms, seq, event_id, type, payload::text AS payload, actor::text AS actor,
    metadata::text AS metadata, created_at
FROM {events}
WHERE channel = $1 AND (ms, seq) > ($2, $3)
ORDER BY ms, seq
LIMIT $4"""

_LATEST = "SELECT last_ms, last_seq FROM {channels} WHERE channel = $1"


class PostgresEventStore:
    # Positions written <milliseconds>-<sequence>; see docs/design/cursor-scope.md.
    cursor_codec: CursorCodec = _CURSOR_CODEC

    """Keep each channel as an ordered log in PostgreSQL tables.

    ``pool`` is an ``asyncpg.Pool`` that belongs to the application: ``close()`` leaves it
    open. The store reserves one of its connections to listen for notifications while it
    waits for events, so the pool needs at least two.

    ``create_tables()`` creates the tables if they do not exist; ``schema_sql()`` returns
    the same SQL for applications that apply it with their own migrations. The tables are
    ``{table_prefix}_events``, ``{table_prefix}_channels`` and
    ``{table_prefix}_event_ids``.

    Publishes to one channel run one at a time, so IDs follow commit order without gaps.
    The idempotency options mean the same as in ``RedisStreamStore``. Once closed, the
    store raises StoreError for every operation.
    """

    def __init__(
        self,
        pool: Any,
        *,
        table_prefix: str = "replayrail",
        idempotency: bool = False,
        idempotency_ttl_seconds: int | None = 86_400,
        duplicate_policy: str = "return_existing",
    ) -> None:
        if _TABLE_PREFIX_RE.fullmatch(table_prefix) is None:
            raise ValueError(
                "table_prefix must match [a-z_][a-z0-9_]* and have at most 40 characters"
            )
        if duplicate_policy not in {"return_existing", "raise"}:
            raise ValueError("duplicate_policy must be 'return_existing' or 'raise'")
        if idempotency_ttl_seconds is not None and idempotency_ttl_seconds <= 0:
            raise ValueError("idempotency_ttl_seconds must be None or greater than zero")
        self._pool = pool
        self.table_prefix = table_prefix
        self._idempotency_enabled = idempotency
        self._idempotency_ttl_seconds = idempotency_ttl_seconds
        self._duplicate_policy = duplicate_policy
        self._serializer = JsonSerializer()
        self._notification_channel = f"{table_prefix}_events"
        names = {
            "events": f"{table_prefix}_events",
            "channels": f"{table_prefix}_channels",
            "event_ids": f"{table_prefix}_event_ids",
        }
        self._schema = _render(_SCHEMA, names)
        self._next_id = _render(_NEXT_ID, names)
        self._insert_event = _render(_INSERT_EVENT, names)
        self._trim = _render(_TRIM, names)
        self._shrink = _render(_SHRINK, names)
        self._find_event_id = _render(_FIND_EVENT_ID, names)
        self._save_event_id = _render(_SAVE_EVENT_ID, names)
        self._delete_expired_event_ids = _render(_DELETE_EXPIRED_EVENT_IDS, names)
        self._oldest = _render(_OLDEST, names)
        self._events_after_sql = _render(_EVENTS_AFTER, names)
        self._latest = _render(_LATEST, names)
        # Reads waiting for events, by channel. A notification wakes them so they query.
        self._waiters: dict[str, set[asyncio.Event]] = {}
        self._listener: Any = None
        self._lost_listener: Any = None
        self._listener_lock = asyncio.Lock()
        self._closed = False
        # Idempotent publishes left before the next cleanup of expired event_ids rows.
        self._publishes_until_cleanup = 0

    def schema_sql(self) -> str:
        """Return the SQL that ``create_tables()`` runs."""
        return self._schema

    async def create_tables(self) -> None:
        """Create the store's tables if they do not exist yet."""
        self._ensure_open()
        try:
            await self._pool.execute(self._schema)
        except Exception as exc:
            raise StoreError("PostgreSQL table creation failed", operation="create_tables") from exc

    async def publish(
        self,
        event: NewEvent,
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> ReplayEvent:
        self._ensure_open()
        try:
            async with self._pool.acquire() as connection, connection.transaction():
                fingerprint = ""
                if self._idempotency_enabled:
                    fingerprint = event_fingerprint(event)
                    await connection.execute(
                        _LOCK_EVENT_ID, f"{self.table_prefix}:{event.event_id}"
                    )
                    existing = await connection.fetchrow(self._find_event_id, event.event_id)
                    if existing is not None:
                        return self._duplicate(event, existing, fingerprint)
                ms, seq, length = await connection.fetchrow(self._next_id, event.channel)
                await connection.execute(
                    self._insert_event,
                    event.channel,
                    ms,
                    seq,
                    event.event_id,
                    event.type,
                    self._serializer.dumps(dict(event.payload)),
                    None if event.actor is None else self._serializer.dumps(dict(event.actor)),
                    self._serializer.dumps(dict(event.metadata)),
                    event.created_at,
                )
                if self._idempotency_enabled:
                    await connection.execute(
                        self._save_event_id,
                        event.event_id,
                        event.channel,
                        ms,
                        seq,
                        fingerprint,
                        self._idempotency_ttl_seconds,
                    )
                excess = _excess(length, maxlen, approximate=approximate)
                if excess:
                    await connection.execute(self._trim, event.channel, excess)
                    await connection.execute(self._shrink, event.channel, excess)
                # Delivered on commit, so a woken read always finds the event.
                await connection.execute(
                    _NOTIFY, self._notification_channel, _notification_payload(event.channel)
                )
        except ReplayRailError:
            raise
        except Exception as exc:
            raise StoreError(
                "PostgreSQL publish failed",
                operation="publish",
                channel=event.channel,
                event_id=event.event_id,
            ) from exc
        if self._idempotency_enabled:
            await self._delete_expired_event_id_rows()
        return _replay_event(event, f"{ms}-{seq}")

    async def _delete_expired_event_id_rows(self) -> None:
        """Delete a batch of event_ids rows whose deduplication window has ended.

        The store's first idempotent publish does it, then every 100th, each time after the
        publish has committed and outside the channel's lock. A failure leaves the rows for
        a later cleanup, and never fails the publish that already succeeded.
        """
        if self._publishes_until_cleanup > 0:
            self._publishes_until_cleanup -= 1
            return
        self._publishes_until_cleanup = _EXPIRED_EVENT_IDS_INTERVAL - 1
        with suppress(Exception):
            await self._pool.execute(self._delete_expired_event_ids, _EXPIRED_EVENT_IDS_BATCH)

    async def replay(
        self,
        channel: str,
        *,
        after: str | None,
        limit: int,
    ) -> list[ReplayEvent]:
        self._ensure_open()
        if after is not None:
            _validate_cursor(channel, after)
        if after == "$":
            return []
        return await self._events_after(
            channel, after, limit, operation="replay", check_history=True
        )

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        """Return up to ``limit`` events after ``after``, waiting for new ones if needed.

        ``block_ms`` has the meaning Redis XREAD gives it: ``None`` returns at once, ``0``
        waits until an event arrives, and a positive value waits at most that many
        milliseconds. Closing the store ends a waiting read with StoreError.
        """
        self._ensure_open()
        _validate_cursor(channel, after)
        cursor = await self.latest_cursor(channel) if after == "$" else after
        if block_ms is None:
            return await self._events_after(channel, cursor, limit, operation="read")
        loop = asyncio.get_running_loop()
        deadline = None if block_ms == 0 else loop.time() + block_ms / 1000
        while True:
            await self._listen()
            # Register before querying, so that an event committed right after the query
            # still wakes this read.
            woken = asyncio.Event()
            waiters = self._waiters.setdefault(channel, set())
            waiters.add(woken)
            try:
                events = await self._events_after(channel, cursor, limit, operation="read")
                if events:
                    return events
                timeout = None if deadline is None else deadline - loop.time()
                if timeout is not None and timeout <= 0:
                    return []
                try:
                    await asyncio.wait_for(woken.wait(), timeout)
                except TimeoutError:
                    return []
                self._ensure_open()
            finally:
                waiters.discard(woken)
                if not waiters and self._waiters.get(channel) is waiters:
                    del self._waiters[channel]

    async def latest_cursor(self, channel: str) -> str:
        self._ensure_open()
        try:
            row = await self._pool.fetchrow(self._latest, channel)
        except Exception as exc:
            raise StoreError(
                "PostgreSQL latest cursor lookup failed",
                operation="latest_cursor",
                channel=channel,
            ) from exc
        if row is None:
            return "0-0"
        return f"{row['last_ms']}-{row['last_seq']}"

    async def healthcheck(self) -> bool:
        self._ensure_open()
        try:
            await self._pool.fetchval("SELECT 1")
        except Exception as exc:
            raise StoreError("PostgreSQL healthcheck failed", operation="healthcheck") from exc
        return True

    async def close(self) -> None:
        """Release the listening connection and end waiting reads. The pool stays open."""
        self._closed = True
        self._wake(None)
        listener, self._listener = self._listener, None
        if listener is not None:
            with suppress(Exception):
                listener.remove_termination_listener(self._on_listener_lost)
                await listener.remove_listener(self._notification_channel, self._on_notification)
        for connection in (listener, self._lost_listener):
            if connection is not None:
                with suppress(Exception):
                    await self._pool.release(connection)
        self._lost_listener = None

    async def _events_after(
        self,
        channel: str,
        after: str | None,
        limit: int,
        *,
        operation: str,
        check_history: bool = False,
    ) -> list[ReplayEvent]:
        try:
            async with self._pool.acquire() as connection:
                if after is None or after == "0-0":
                    # Nothing to check: one statement reads under its own snapshot.
                    rows = await connection.fetch(self._events_after_sql, channel, 0, 0, limit)
                else:
                    # The retention check and the batch read share one snapshot, so a
                    # trim that commits between them cannot drop events from the batch.
                    async with connection.transaction(isolation="repeatable_read", readonly=True):
                        oldest = await connection.fetchrow(self._oldest, channel)
                        oldest_id = None if oldest is None else (oldest["ms"], oldest["seq"])
                        ms, seq = parse_stream_id(after)
                        if oldest_id is not None and (ms, seq) < oldest_id:
                            raise ReplayWindowExpiredError(
                                "requested replay cursor is older than retained history"
                            )
                        rows = await connection.fetch(
                            self._events_after_sql, channel, ms, seq, limit
                        )
                        if check_history and not rows:
                            latest = await connection.fetchrow(self._latest, channel)
                            _raise_if_outside_history(
                                (ms, seq), latest, retained=oldest_id is not None
                            )
        except ReplayRailError:
            raise
        except Exception as exc:
            raise StoreError(
                f"PostgreSQL {operation} failed",
                operation=operation,
                channel=channel,
                after=after,
                limit=limit,
            ) from exc
        return [self._row_to_event(channel, row) for row in rows]

    def _duplicate(self, event: NewEvent, existing: Any, fingerprint: str) -> ReplayEvent:
        stream_id = f"{existing['ms']}-{existing['seq']}"
        if existing["fingerprint"] != fingerprint:
            raise DuplicateEventConflictError(
                "event_id was already used for different event content",
                event_id=event.event_id,
            )
        if self._duplicate_policy == "raise":
            raise DuplicateEventError(
                "event_id has already been published",
                event_id=event.event_id,
                existing_stream_id=stream_id,
            )
        return _replay_event(event, stream_id)

    def _row_to_event(self, channel: str, row: Mapping[str, Any]) -> ReplayEvent:
        actor = row["actor"]
        return ReplayEvent(
            id=f"{row['ms']}-{row['seq']}",
            channel=channel,
            type=row["type"],
            payload=self._serializer.loads(row["payload"]),
            actor=None if actor is None else self._serializer.loads(actor),
            metadata=self._serializer.loads(row["metadata"]),
            created_at=row["created_at"],
            event_id=row["event_id"],
        )

    async def _listen(self) -> None:
        """Open the listening connection, unless it is already open."""
        self._ensure_open()
        if self._listener is not None:
            return
        async with self._listener_lock:
            if self._listener is not None:
                return
            lost, self._lost_listener = self._lost_listener, None
            if lost is not None:
                # The pool replaces a connection that is returned closed.
                with suppress(Exception):
                    await self._pool.release(lost)
            max_size = getattr(self._pool, "get_max_size", None)
            if max_size is not None and max_size() < 2:
                # Listening takes one connection for as long as the store waits, and the
                # read queries on another, so with one connection it would wait forever.
                raise StoreError(
                    "PostgreSQL reads that wait need a pool of at least two connections",
                    operation="read",
                )
            try:
                connection = await self._pool.acquire()
            except Exception as exc:
                raise StoreError("PostgreSQL listen failed", operation="read") from exc
            try:
                await connection.add_listener(self._notification_channel, self._on_notification)
                connection.add_termination_listener(self._on_listener_lost)
            except BaseException as exc:
                with suppress(Exception):
                    await self._pool.release(connection)
                if isinstance(exc, Exception):
                    raise StoreError("PostgreSQL listen failed", operation="read") from exc
                raise
            self._listener = connection

    def _on_notification(self, connection: Any, pid: int, name: str, payload: str) -> None:
        del connection, pid, name
        self._wake(payload or None)

    def _on_listener_lost(self, connection: Any) -> None:
        # Wake every waiting read: each one queries, then listens on a new connection.
        if connection is self._listener:
            self._listener = None
            self._lost_listener = connection
        self._wake(None)

    def _wake(self, channel: str | None) -> None:
        """Wake the reads waiting on ``channel``, or every waiting read for None."""
        if channel is None:
            groups = list(self._waiters.values())
        else:
            groups = [self._waiters.get(channel, set())]
        for waiters in groups:
            for woken in waiters:
                woken.set()

    def _ensure_open(self) -> None:
        if self._closed:
            raise StoreError("PostgreSQL event store is closed")


def _render(template: str, names: Mapping[str, str]) -> str:
    for key, value in names.items():
        template = template.replace("{" + key + "}", value)
    return template


def _raise_if_outside_history(
    position: tuple[int, int], latest: Mapping[str, Any] | None, *, retained: bool
) -> None:
    """Raise CursorOutsideHistoryError for a cursor outside the channel's current history.

    replay() calls it after an empty batch, under the snapshot of the retention check
    (docs/design/cursor-scope.md). Rule 1: the cursor is ahead of the channel's last
    position, or the channel has no row. Rule 2: no event is left, but the channel's row
    remembers a later position, so the events after the cursor existed and are gone.
    """
    if latest is None or position > (latest["last_ms"], latest["last_seq"]):
        raise CursorOutsideHistoryError("cursor is ahead of the channel's newest event")
    if not retained and position < (latest["last_ms"], latest["last_seq"]):
        raise CursorOutsideHistoryError("the events after the cursor are gone")


def _validate_cursor(channel: str, cursor: str) -> None:
    """Check a cursor as every store does, and also that the bigint columns can hold it."""
    ChannelCursors(_CURSOR_CODEC, channel).validate(cursor, allow_live=True)


def _excess(length: int, maxlen: int | None, *, approximate: bool) -> int:
    """How many of the channel's oldest events to delete, if any."""
    if maxlen is None or length <= maxlen:
        return 0
    excess = length - maxlen
    # Approximate trimming waits until the excess reaches 10% of maxlen.
    if approximate and excess < max(1, maxlen // 10):
        return 0
    return excess


def _notification_payload(channel: str) -> str:
    # An empty payload wakes every waiting read, for names that do not fit in a payload.
    if len(channel.encode("utf-8")) > _MAX_NOTIFY_PAYLOAD_BYTES:
        return ""
    return channel


def _replay_event(event: NewEvent, stream_id: str) -> ReplayEvent:
    return ReplayEvent(
        id=stream_id,
        channel=event.channel,
        type=event.type,
        payload=dict(event.payload),
        actor=dict(event.actor) if event.actor is not None else None,
        metadata=dict(event.metadata),
        created_at=event.created_at,
        event_id=event.event_id,
    )
