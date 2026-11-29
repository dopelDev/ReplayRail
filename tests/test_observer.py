"""Core observability hooks: published, replayed and failed (docs/design/observability.md)."""

from __future__ import annotations

import logging
from typing import Any

import pytest

from replayrail import (
    DuplicateEventError,
    Failed,
    InvalidChannelError,
    InvalidCursorError,
    Published,
    Replayed,
    ReplayRail,
    ReplayRailConfig,
    ReplayRailObserver,
    ReplayWindowExpiredError,
    StoreError,
)
from replayrail.events import NewEvent, ReplayEvent
from replayrail.stores.memory import MemoryEventStore


class RecordingObserver(ReplayRailObserver):
    def __init__(self) -> None:
        self.observations: list[Any] = []

    def published(self, published: Published) -> None:
        self.observations.append(published)

    def replayed(self, replayed: Replayed) -> None:
        self.observations.append(replayed)

    def failed(self, failed: Failed) -> None:
        self.observations.append(failed)


class FailingStore(MemoryEventStore):
    """A memory store whose publish, replay and read raise ``error``."""

    def __init__(self, error: Exception) -> None:
        super().__init__()
        self.error = error

    async def publish(
        self,
        event: NewEvent,
        *,
        maxlen: int | None = None,
        approximate: bool = True,
    ) -> ReplayEvent:
        del event, maxlen, approximate
        raise self.error

    async def replay(self, channel: str, *, after: str | None, limit: int) -> list[ReplayEvent]:
        del channel, after, limit
        raise self.error

    async def read(
        self,
        channel: str,
        *,
        after: str,
        block_ms: int | None,
        limit: int,
    ) -> list[ReplayEvent]:
        del channel, after, block_ms, limit
        raise self.error


async def publish_order(rail: ReplayRail) -> ReplayEvent:
    return await rail.publish(channel="orders", event_type="order.created", payload={})


@pytest.mark.asyncio
async def test_published_receives_the_stored_event() -> None:
    observer = RecordingObserver()
    rail = ReplayRail(MemoryEventStore(), observer=observer)

    event = await publish_order(rail)

    assert observer.observations == [Published(event)]


@pytest.mark.asyncio
async def test_published_reports_a_deduplicated_publish() -> None:
    observer = RecordingObserver()
    rail = ReplayRail(MemoryEventStore(idempotency=True), observer=observer)
    event = rail.prepare_event(channel="orders", event_type="order.created", payload={})

    first = await rail.publish_event(event)
    again = await rail.publish_event(event)

    assert again.id == first.id
    assert observer.observations == [Published(first), Published(again)]


@pytest.mark.asyncio
async def test_a_store_error_on_publish_reports_failed() -> None:
    observer = RecordingObserver()
    error = StoreError("store unavailable")
    rail = ReplayRail(FailingStore(error), observer=observer)

    with pytest.raises(StoreError):
        await publish_order(rail)

    assert observer.observations == [Failed("publish", "orders", error)]


@pytest.mark.asyncio
async def test_an_unexpected_error_on_publish_reports_failed() -> None:
    observer = RecordingObserver()
    error = RuntimeError("unexpected")
    rail = ReplayRail(FailingStore(error), observer=observer)

    with pytest.raises(RuntimeError):
        await publish_order(rail)

    assert observer.observations == [Failed("publish", "orders", error)]


@pytest.mark.asyncio
async def test_invalid_input_and_duplicates_are_not_failures() -> None:
    observer = RecordingObserver()
    store = MemoryEventStore(idempotency=True, duplicate_policy="raise")
    rail = ReplayRail(store, observer=observer)
    event = rail.prepare_event(channel="orders", event_type="order.created", payload={})
    published = await rail.publish_event(event)

    with pytest.raises(InvalidChannelError):
        await rail.publish(channel="orders!", event_type="order.created", payload={})
    with pytest.raises(DuplicateEventError):
        await rail.publish_event(event)

    assert observer.observations == [Published(published)]


@pytest.mark.asyncio
async def test_replayed_reports_the_count() -> None:
    observer = RecordingObserver()
    rail = ReplayRail(MemoryEventStore(), observer=observer)
    await publish_order(rail)
    await publish_order(rail)
    observer.observations.clear()

    events = await rail.replay("orders", after="0-0")

    assert len(events) == 2
    assert observer.observations == [Replayed("orders", "0-0", 2)]


@pytest.mark.asyncio
async def test_store_errors_on_replay_and_read_report_failed() -> None:
    observer = RecordingObserver()
    error = StoreError("store unavailable")
    rail = ReplayRail(FailingStore(error), observer=observer)

    with pytest.raises(StoreError):
        await rail.replay("orders", after="0-0")
    with pytest.raises(StoreError):
        await rail.read("orders", after="0-0", block_ms=0)

    assert observer.observations == [
        Failed("replay", "orders", error),
        Failed("read", "orders", error),
    ]


@pytest.mark.asyncio
async def test_invalid_and_expired_cursors_are_not_failures() -> None:
    observer = RecordingObserver()
    config = ReplayRailConfig(max_stream_length=2, websocket_batch_size=2, default_replay_limit=2)
    rail = ReplayRail(MemoryEventStore(), config=config, observer=observer)
    first = await publish_order(rail)
    await publish_order(rail)
    await publish_order(rail)
    observer.observations.clear()

    with pytest.raises(InvalidCursorError):
        await rail.replay("orders", after="not-a-cursor")
    with pytest.raises(ReplayWindowExpiredError):
        await rail.replay("orders", after=first.id)

    assert observer.observations == []


@pytest.mark.asyncio
async def test_a_failing_observer_is_logged_and_the_publish_completes(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class BrokenObserver(ReplayRailObserver):
        def published(self, published: Published) -> None:
            del published
            raise RuntimeError("metrics backend unavailable")

    rail = ReplayRail(MemoryEventStore(), observer=BrokenObserver())

    with caplog.at_level(logging.ERROR, logger="replayrail"):
        event = await publish_order(rail)

    assert await rail.replay("orders", after="0-0") == [event]
    [record] = [record for record in caplog.records if record.name == "replayrail"]
    assert record.levelno == logging.ERROR
    assert record.exc_info is not None
    assert "published" in record.getMessage()


@pytest.mark.asyncio
async def test_without_an_observer_nothing_is_reported() -> None:
    rail = ReplayRail(MemoryEventStore())

    event = await publish_order(rail)

    assert rail.observer is None
    assert await rail.replay("orders", after="0-0") == [event]
