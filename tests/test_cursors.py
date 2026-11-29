"""The cursor codecs and the protocol's sentinels (docs/design/cursor-scope.md)."""

from typing import Any

import pytest

from replayrail import ReplayRail
from replayrail.cursors import MS_SEQ, ChannelCursors, MsSeqCodec, codec_of
from replayrail.errors import InvalidCursorError
from replayrail.stores.memory import MemoryEventStore
from replayrail.stores.postgres import PostgresEventStore
from replayrail.stores.redis import RedisStreamStore


def test_ms_seq_orders_positions_by_their_two_parts() -> None:
    assert MS_SEQ.compare("orders", "9-0", "10-0") == -1
    assert MS_SEQ.compare("orders", "10-2", "10-2") == 0
    assert MS_SEQ.compare("orders", "10-10", "10-9") == 1


@pytest.mark.parametrize("cursor", ["1-0", "00-0", "x", f"{2**64}-0"])
def test_ms_seq_validates_like_parse_stream_id(cursor: str) -> None:
    if cursor == "1-0":
        MS_SEQ.validate("orders", cursor)
    else:
        with pytest.raises(InvalidCursorError):
            MS_SEQ.validate("orders", cursor)


def test_an_ms_seq_codec_can_take_a_smaller_range() -> None:
    codec = MsSeqCodec(max_part=2**63 - 1)

    codec.validate("orders", f"{2**63 - 1}-0")
    with pytest.raises(InvalidCursorError):
        codec.validate("orders", f"{2**63}-0")


def test_each_store_has_its_codec() -> None:
    assert MemoryEventStore.cursor_codec is MS_SEQ
    assert RedisStreamStore.cursor_codec is MS_SEQ
    postgres_codec: Any = PostgresEventStore.cursor_codec
    assert postgres_codec.max_part == 2**63 - 1


def test_a_store_without_a_codec_gets_ms_seq() -> None:
    assert codec_of(object()) is MS_SEQ


class Positions:
    """A codec that records what it is asked, to show that sentinels never reach it."""

    def __init__(self) -> None:
        self.calls: list[str] = []

    def validate(self, channel: str, cursor: str) -> None:
        self.calls.append(f"validate {cursor}")

    def compare(self, channel: str, left: str, right: str) -> int:
        self.calls.append(f"compare {left} {right}")
        return (int(left) > int(right)) - (int(left) < int(right))


def test_sentinels_are_handled_before_the_codec() -> None:
    codec = Positions()
    cursors = ChannelCursors(codec, "orders")

    cursors.validate("0-0")
    cursors.validate("$", allow_live=True)
    assert cursors.lt("0-0", "5")
    assert cursors.gt("5", "0-0")
    assert cursors.compare("0-0", "0-0") == 0
    assert codec.calls == []

    assert cursors.gt("10", "9")
    assert codec.calls == ["compare 10 9"]


@pytest.mark.parametrize("cursor", ["$", ""])
def test_a_live_or_empty_cursor_is_invalid_where_a_position_is_needed(cursor: str) -> None:
    with pytest.raises(InvalidCursorError):
        ChannelCursors(MS_SEQ, "orders").validate(cursor)


@pytest.mark.asyncio
async def test_the_rail_validates_with_the_store_codec() -> None:
    class IntegerMemoryStore(MemoryEventStore):
        cursor_codec: Any = Positions()

    store = IntegerMemoryStore()
    rail = ReplayRail(store)

    # The rail hands "7" to the store's codec instead of rejecting it as ms-seq. The
    # memory store itself still reads ms-seq, so its own check rejects it next.
    with pytest.raises(InvalidCursorError):
        await rail.replay("orders", after="7")
    assert store.cursor_codec.calls == ["validate 7"]
    assert rail.cursor_codec is store.cursor_codec
