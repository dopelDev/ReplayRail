"""How the core reads a store's cursors. See docs/design/cursor-scope.md.

The core and the WebSocket adapter never parse a cursor themselves. They ask the store's
``CursorCodec``, so each store keeps its own position format, and clients treat cursors as
opaque strings. ``0-0`` and ``$`` are sentinels of the protocol rather than positions: the
core handles them before it asks the codec, so a codec only ever sees positions.
"""

from __future__ import annotations

from typing import Any, Protocol

from .errors import InvalidCursorError
from .events import parse_stream_id

# The start of the retained history, before every position of every store.
START = "0-0"
# A live start, which ReplayRail resolves to the newest position with latest_cursor().
LIVE = "$"


class CursorCodec(Protocol):
    """Checks and orders the positions of one store."""

    def validate(self, channel: str, cursor: str) -> None:
        """Raise InvalidCursorError if the store cannot use ``cursor`` in ``channel``."""
        ...

    def compare(self, channel: str, left: str, right: str) -> int:
        """Return -1, 0 or 1 as ``left`` comes before, at or after ``right``.

        Both are positions of ``channel``; positions of different channels are never
        compared.
        """
        ...


class MsSeqCodec:
    """Positions written ``<milliseconds>-<sequence>``, as Redis stream IDs are.

    It accepts the valid cursors of docs/design/cursor-contract.md, with each part at
    most ``max_part``.
    """

    def __init__(self, *, max_part: int = 2**64 - 1) -> None:
        self.max_part = max_part

    def validate(self, channel: str, cursor: str) -> None:
        del channel
        if max(parse_stream_id(cursor)) > self.max_part:
            raise InvalidCursorError(f"stream cursor parts must be at most {self.max_part}")

    def compare(self, channel: str, left: str, right: str) -> int:
        del channel
        before, after = parse_stream_id(left), parse_stream_id(right)
        return (before > after) - (before < after)


# The codec of the memory and Redis stores, and of any store without its own.
MS_SEQ = MsSeqCodec()


def codec_of(store: Any) -> CursorCodec:
    """Return the store's ``cursor_codec``, or MS_SEQ for a store without one."""
    codec: CursorCodec | None = getattr(store, "cursor_codec", None)
    return MS_SEQ if codec is None else codec


class ChannelCursors:
    """The cursors of one channel, with the protocol's sentinels and a store's codec."""

    def __init__(self, codec: CursorCodec, channel: str) -> None:
        self.codec = codec
        self.channel = channel

    def validate(self, cursor: str, *, allow_live: bool = False) -> None:
        """Raise InvalidCursorError unless ``cursor`` is a sentinel or a valid position."""
        if cursor == START or (allow_live and cursor == LIVE):
            return
        if not isinstance(cursor, str) or not cursor:
            raise InvalidCursorError("stream cursor must be a non-empty string")
        self.codec.validate(self.channel, cursor)

    def compare(self, left: str, right: str) -> int:
        """Like CursorCodec.compare(), with ``0-0`` before every position."""
        if left == right:
            return 0
        if left == START:
            return -1
        if right == START:
            return 1
        return self.codec.compare(self.channel, left, right)

    def gt(self, left: str, right: str) -> bool:
        return self.compare(left, right) > 0

    def lt(self, left: str, right: str) -> bool:
        return self.compare(left, right) < 0
