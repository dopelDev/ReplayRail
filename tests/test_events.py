from datetime import UTC, datetime

import pytest

from replayrail.errors import (
    InvalidChannelError,
    InvalidCursorError,
    InvalidEventIdError,
    InvalidEventTypeError,
    SerializationError,
)
from replayrail.events import (
    NewEvent,
    ReplayEvent,
    datetime_from_wire,
    datetime_to_wire,
    generate_event_id,
    new_event_from_dict,
    new_event_to_dict,
    parse_stream_id,
    replay_event_from_dict,
    replay_event_to_dict,
    utc_now,
    validate_channel,
    validate_event_id,
    validate_event_type,
)


def test_valid_channel_passes() -> None:
    validate_channel("restaurant:123/orders.main")


def test_empty_channel_fails() -> None:
    with pytest.raises(InvalidChannelError):
        validate_channel("")


def test_invalid_event_type_fails() -> None:
    with pytest.raises(InvalidEventTypeError):
        validate_event_type("order created")


def test_generate_event_id_returns_non_empty_string() -> None:
    assert generate_event_id()


def test_validate_event_id_accepts_uuid_like_string() -> None:
    validate_event_id("b6d8c2f1-7e35-4f86-9a67-8d9c8fdd1c55")


def test_validate_event_id_rejects_empty_string() -> None:
    with pytest.raises(InvalidEventIdError):
        validate_event_id("")


def test_validate_event_id_rejects_spaces() -> None:
    with pytest.raises(InvalidEventIdError):
        validate_event_id("event id")


def test_validate_event_id_rejects_long_strings() -> None:
    with pytest.raises(InvalidEventIdError):
        validate_event_id("a" * 129)


def test_new_event_auto_generates_event_id() -> None:
    event = NewEvent(channel="orders", type="order.created", payload={})

    assert event.event_id


def test_replay_event_has_event_id() -> None:
    event = ReplayEvent(
        id="1-0",
        channel="orders",
        type="order.created",
        payload={},
        actor=None,
        metadata={},
        created_at=utc_now(),
        event_id="evt_123",
    )

    assert event.event_id == "evt_123"


def test_datetime_serialization_roundtrip() -> None:
    value = utc_now()
    parsed = datetime_from_wire(datetime_to_wire(value))

    assert parsed.tzinfo == UTC
    assert parsed == value.astimezone(UTC)


def test_new_event_to_dict_includes_event_id() -> None:
    event = NewEvent(channel="orders", type="order.created", payload={}, event_id="evt_123")

    data = new_event_to_dict(event)

    assert data["event_id"] == "evt_123"


def test_new_event_from_dict_roundtrips() -> None:
    event = NewEvent(
        channel="orders",
        type="order.created",
        payload={"order_id": "ord_123"},
        actor={"type": "user", "id": "42"},
        metadata={"source": "test"},
        created_at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        event_id="evt_123",
    )

    parsed = new_event_from_dict(new_event_to_dict(event))

    assert parsed == event


def test_replay_event_to_dict_includes_id_and_event_id() -> None:
    event = ReplayEvent(
        id="1-0",
        channel="orders",
        type="order.created",
        payload={},
        actor=None,
        metadata={},
        created_at=utc_now(),
        event_id="evt_123",
    )

    data = replay_event_to_dict(event)

    assert data["id"] == "1-0"
    assert data["event_id"] == "evt_123"


def test_replay_event_from_dict_roundtrips() -> None:
    event = ReplayEvent(
        id="1-0",
        channel="orders",
        type="order.created",
        payload={"order_id": "ord_123"},
        actor={"type": "user", "id": "42"},
        metadata={"source": "test"},
        created_at=datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC),
        event_id="evt_123",
    )

    parsed = replay_event_from_dict(replay_event_to_dict(event))

    assert parsed == event


def test_event_from_dict_rejects_missing_required_fields() -> None:
    with pytest.raises(SerializationError):
        new_event_from_dict({"event_id": "evt_123"})


def test_event_from_dict_rejects_invalid_event_id() -> None:
    data = {
        "event_id": "invalid id",
        "channel": "orders",
        "type": "order.created",
        "payload": {},
        "actor": None,
        "metadata": {},
        "created_at": "2026-01-02T03:04:05Z",
    }

    with pytest.raises(InvalidEventIdError):
        new_event_from_dict(data)


def test_event_from_dict_rejects_invalid_created_at() -> None:
    data = {
        "event_id": "evt_123",
        "channel": "orders",
        "type": "order.created",
        "payload": {},
        "actor": None,
        "metadata": {},
        "created_at": "not-a-date",
    }

    with pytest.raises(SerializationError):
        new_event_from_dict(data)


# Cursors: the valid form of docs/design/cursor-contract.md


@pytest.mark.parametrize(
    ("cursor", "parsed"),
    [
        ("0-0", (0, 0)),
        ("1795904914259-0", (1795904914259, 0)),
        ("1-10", (1, 10)),
        (f"{2**64 - 1}-{2**64 - 1}", (2**64 - 1, 2**64 - 1)),
    ],
)
def test_valid_cursors_parse_into_their_two_parts(cursor: str, parsed: tuple[int, int]) -> None:
    assert parse_stream_id(cursor) == parsed


INVALID_CURSORS = {
    "empty": "",
    "one part": "1795904914259",
    "three parts": "1-2-3",
    "a sign": "+1-0",
    "a space": " 1-0",
    "a newline": "1-0\n",
    "non-ASCII digits": "\u0661\u0662\u0663-\u0660",
    "a padded sentinel": "00-0",
    "a padded part": "0001-0",
    "a padded sequence": "1-01",
    "21 digits": f"{10**20}-0",
    "5000 digits": "9" * 5000 + "-0",
    "20 digits above 2**64 - 1": "99999999999999999999-0",
    "a sequence of 2**64": f"0-{2**64}",
}


@pytest.mark.parametrize("cursor", list(INVALID_CURSORS.values()), ids=list(INVALID_CURSORS))
def test_cursors_outside_the_valid_form_raise(cursor: str) -> None:
    with pytest.raises(InvalidCursorError):
        parse_stream_id(cursor)
