"""Memory-store details. The behaviors that every store shares are tested in
tests/test_store_contract.py."""

import pytest

from replayrail.errors import StoreError
from replayrail.events import NewEvent, stream_id_gt
from replayrail.stores import memory
from replayrail.stores.memory import MemoryEventStore


@pytest.mark.asyncio
async def test_a_closed_memory_store_rejects_every_operation() -> None:
    # The Redis store keeps working after close(), because its client reconnects.
    store = MemoryEventStore()
    await store.close()

    with pytest.raises(StoreError):
        await store.healthcheck()
    with pytest.raises(StoreError):
        await store.publish(NewEvent(channel="orders", type="order.created", payload={}))
    with pytest.raises(StoreError):
        await store.replay("orders", after=None, limit=10)
    with pytest.raises(StoreError):
        await store.read("orders", after="0-0", block_ms=None, limit=10)


class FakeClock:
    """Stands in for the time module in replayrail.stores.memory."""

    def __init__(self, now: float) -> None:
        self.now = now

    def time(self) -> float:
        return self.now


@pytest.mark.asyncio
async def test_positions_keep_growing_when_the_clock_goes_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(1_800_000_000.0)
    monkeypatch.setattr(memory, "time", clock)
    store = MemoryEventStore()
    first = await store.publish(NewEvent(channel="orders", type="order.created", payload={}))
    clock.now -= 60  # The wall clock goes back a minute.
    second = await store.publish(NewEvent(channel="orders", type="order.created", payload={}))

    assert stream_id_gt(second.id, first.id)
    replayed = await store.replay("orders", after=first.id, limit=10)
    assert [event.id for event in replayed] == [second.id]
