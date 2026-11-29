from __future__ import annotations

import inspect
import warnings
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from .config import ReplayRailConfig
from .cursors import ChannelCursors, CursorCodec, codec_of
from .errors import InvalidCursorError, ReplayRailError, StoreError
from .events import (
    JsonMapping,
    NewEvent,
    ReplayEvent,
    generate_event_id,
    validate_channel,
    validate_event_id,
    validate_event_type,
)
from .observer import Failed, Published, Replayed, ReplayRailObserver, notify
from .serializers import JsonSerializer
from .store import EventStore


class ReplayRail:
    def __init__(
        self,
        store: EventStore,
        *,
        config: ReplayRailConfig | None = None,
        observer: ReplayRailObserver | None = None,
    ) -> None:
        self.store = store
        self.config = config or ReplayRailConfig()
        self.observer = observer
        self._cursor_codec = codec_of(store)
        if getattr(store, "latest_cursor", None) is None:
            warnings.warn(
                "an event store without latest_cursor() is deprecated, and ReplayRail 0.4.0 "
                "will require it: without it, live reads resolve '$' again on every read "
                "and can miss events",
                DeprecationWarning,
                stacklevel=2,
            )
        self._apply_config_to_compatible_store()

    @property
    def cursor_codec(self) -> CursorCodec:
        """The store's cursor codec, or MS_SEQ if the store has none.

        See docs/design/cursor-scope.md.
        """
        return self._cursor_codec

    def channel_cursors(self, channel: str) -> ChannelCursors:
        """Check and compare the cursors of ``channel`` with the store's codec."""
        return ChannelCursors(self._cursor_codec, channel)

    async def publish(
        self,
        *,
        channel: str,
        event_type: str,
        payload: JsonMapping,
        actor: Mapping[str, Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        created_at: datetime | None = None,
    ) -> ReplayEvent:
        event = self.prepare_event(
            channel=channel,
            event_type=event_type,
            payload=payload,
            actor=actor,
            metadata=metadata,
            event_id=event_id,
            created_at=created_at,
        )
        return await self.publish_event(event)

    def prepare_event(
        self,
        *,
        channel: str,
        event_type: str,
        payload: JsonMapping,
        actor: Mapping[str, Any] | None = None,
        metadata: Mapping[str, Any] | None = None,
        event_id: str | None = None,
        created_at: datetime | None = None,
    ) -> NewEvent:
        validate_channel(channel)
        validate_event_type(event_type)
        resolved_event_id = event_id or generate_event_id()
        validate_event_id(resolved_event_id)
        resolved_created_at = created_at or datetime.now(UTC)
        self._validate_created_at(resolved_created_at)
        event = NewEvent(
            channel=channel,
            type=event_type,
            payload=dict(payload),
            actor=dict(actor) if actor is not None else None,
            metadata=dict(metadata or {}),
            created_at=resolved_created_at,
            event_id=resolved_event_id,
        )
        self._validate_event_serializable(event)
        return event

    async def publish_event(self, event: NewEvent) -> ReplayEvent:
        validate_channel(event.channel)
        validate_event_type(event.type)
        validate_event_id(event.event_id)
        self._validate_created_at(event.created_at)
        self._validate_event_serializable(event)
        try:
            stored = await self.store.publish(
                event,
                maxlen=self.config.max_stream_length,
                approximate=self.config.trim_approximate,
            )
        except Exception as exc:
            self._report_failure("publish", event.channel, exc)
            raise
        if self.observer is not None:
            notify(self.observer.published, Published(stored))
        return stored

    async def replay(
        self,
        channel: str,
        *,
        after: str | None = None,
        limit: int | None = None,
    ) -> list[ReplayEvent]:
        validate_channel(channel)
        if after is not None:
            self.channel_cursors(channel).validate(after, allow_live=True)
        resolved_limit = self._resolve_limit(limit)
        try:
            events = await self.store.replay(channel, after=after, limit=resolved_limit)
        except Exception as exc:
            self._report_failure("replay", channel, exc)
            raise
        if self.observer is not None:
            notify(self.observer.replayed, Replayed(channel, after, len(events)))
        return events

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None = None,
        limit: int | None = None,
    ) -> list[ReplayEvent]:
        """Return up to ``limit`` events after ``after``, waiting for new ones if needed.

        ``block_ms`` defaults to ``config.websocket_read_block_ms``. ``0`` waits until an
        event arrives, and a positive value waits at most that many milliseconds.
        """
        validate_channel(channel)
        self.channel_cursors(channel).validate(after, allow_live=True)
        resolved_limit = self._resolve_limit(limit)
        resolved_block_ms = self.config.websocket_read_block_ms if block_ms is None else block_ms
        try:
            return await self.store.read(
                channel,
                after=after,
                block_ms=resolved_block_ms,
                limit=resolved_limit,
            )
        except Exception as exc:
            self._report_failure("read", channel, exc)
            raise

    async def latest_cursor(self, channel: str) -> str:
        """Return a cursor from which ``read()`` yields only events published from now on.

        Stores that implement ``latest_cursor(channel)`` return the ID of the newest event,
        or ``"0-0"`` for an empty channel. Other stores get ``"$"``, which a store resolves
        on each read, so events published between two reads can be missed.
        """
        validate_channel(channel)
        store_latest_cursor = getattr(self.store, "latest_cursor", None)
        if store_latest_cursor is None:
            return "$"
        cursor: str = await store_latest_cursor(channel)
        return cursor

    async def close(self) -> None:
        await self.store.close()

    async def healthcheck(self) -> bool:
        healthcheck = getattr(self.store, "healthcheck", None)
        if healthcheck is None:
            return True
        result = healthcheck()
        if inspect.isawaitable(result):
            return bool(await result)
        return bool(result)

    def _report_failure(self, operation: str, channel: str, error: Exception) -> None:
        # Invalid input, expired cursors and duplicates are ReplayRailErrors raised on
        # purpose; only store failures and unexpected exceptions are failures.
        if self.observer is None:
            return
        if isinstance(error, ReplayRailError) and not isinstance(error, StoreError):
            return
        notify(self.observer.failed, Failed(operation, channel, error))

    def _resolve_limit(self, limit: int | None) -> int:
        resolved = self.config.default_replay_limit if limit is None else limit
        if resolved <= 0:
            raise InvalidCursorError("limit must be greater than zero")
        return resolved

    def _apply_config_to_compatible_store(self) -> None:
        if self.config.stream_prefix == "rr":
            return
        if hasattr(self.store, "stream_prefix"):
            self.store.stream_prefix = self.config.stream_prefix

    def _validate_event_serializable(self, event: NewEvent) -> None:
        serializer = JsonSerializer()
        serializer.dumps(event.payload)
        if event.actor is not None:
            serializer.dumps(event.actor)
        serializer.dumps(event.metadata)

    def _validate_created_at(self, created_at: datetime) -> None:
        if created_at.tzinfo is None or created_at.utcoffset() is None:
            raise ReplayRailError("created_at must be timezone-aware")
