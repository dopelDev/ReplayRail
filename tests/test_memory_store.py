"""Memory-store details. The behaviors that every store shares are tested in
tests/test_store_contract.py."""

import pytest

from replayrail.errors import StoreError
from replayrail.events import NewEvent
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
