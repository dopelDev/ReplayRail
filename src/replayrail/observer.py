"""Observability hooks. See docs/design/observability.md."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass

from .events import ReplayEvent

logger = logging.getLogger("replayrail")


@dataclass(frozen=True, slots=True)
class Published:
    """``publish()`` or ``publish_event()`` stored ``event``, possibly a deduplicated one."""

    event: ReplayEvent


@dataclass(frozen=True, slots=True)
class Replayed:
    """``replay()`` returned ``count`` events of ``channel`` after ``after``."""

    channel: str
    after: str | None
    count: int


@dataclass(frozen=True, slots=True)
class Failed:
    """``operation`` ("publish", "replay" or "read") raised ``error``.

    Only StoreError and exceptions that are not a ReplayRailError are reported: invalid
    input, expired cursors and duplicate events are not failures.
    """

    operation: str
    channel: str | None
    error: Exception


class ReplayRailObserver:
    """Receives observations from ReplayRail. Every method does nothing by default.

    Subclass it and override only the methods you need. Methods are called synchronously
    and should only record values. If one raises, ReplayRail logs the exception under the
    "replayrail" logger and carries on.
    """

    def published(self, published: Published) -> None:
        """An event was stored."""

    def replayed(self, replayed: Replayed) -> None:
        """A replay returned events."""

    def failed(self, failed: Failed) -> None:
        """A store operation failed."""


def notify[T](callback: Callable[[T], None], observation: T) -> None:
    """Call an observer method, and log instead of raising if it fails."""
    try:
        callback(observation)
    except Exception:
        logger.exception("ReplayRail observer %s failed", getattr(callback, "__name__", callback))
