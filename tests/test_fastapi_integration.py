from __future__ import annotations

from typing import Any

import pytest

fastapi = pytest.importorskip("fastapi")
testclient = pytest.importorskip("fastapi.testclient")
WebSocket = fastapi.WebSocket

from replayrail import ReplayRail, ReplayRailConfig, ReplayRailObserver
from replayrail.events import ReplayEvent, utc_now
from replayrail.integrations.fastapi import ReplayRailWebSocket, event_to_dict
from replayrail.stores.memory import MemoryEventStore


def create_app(
    config: ReplayRailConfig | None = None,
    authorize: Any = None,
    observer: Any = None,
) -> Any:
    app = fastapi.FastAPI()
    resolved_config = config or ReplayRailConfig(
        websocket_read_block_ms=100,
        websocket_batch_size=10,
    )
    rail = ReplayRail(MemoryEventStore(), config=resolved_config, observer=observer)
    websocket_adapter = ReplayRailWebSocket(rail, authorize=authorize)

    @app.post("/events/{channel:path}")
    async def publish_event(channel: str, body: dict[str, Any]) -> dict[str, str]:
        event = await rail.publish(
            channel=channel,
            event_type=str(body["type"]),
            payload=dict(body.get("payload", {})),
        )
        return {"id": event.id, "event_id": event.event_id}

    @app.websocket("/ws/{channel:path}")
    async def websocket_endpoint(websocket: WebSocket, channel: str) -> None:
        await websocket_adapter.subscribe(websocket, channel=channel)

    return app


def test_websocket_connects() -> None:
    client = testclient.TestClient(create_app())

    with client.websocket_connect("/ws/orders"):
        pass


def test_published_event_is_delivered() -> None:
    client = testclient.TestClient(create_app())

    with client.websocket_connect("/ws/orders") as websocket:
        client.post(
            "/events/orders",
            json={"type": "order.created", "payload": {"order_id": "ord_123"}},
        )
        event = websocket.receive_json()

    assert event["type"] == "order.created"
    assert event["payload"] == {"order_id": "ord_123"}
    assert event["event_id"]


def test_client_with_last_event_id_receives_replayed_events() -> None:
    client = testclient.TestClient(create_app())
    client.post(
        "/events/orders",
        json={"type": "order.created", "payload": {"order_id": "ord_123"}},
    )

    with client.websocket_connect("/ws/orders?last_event_id=0-0") as websocket:
        event = websocket.receive_json()

    assert event["type"] == "order.created"
    assert event["event_id"]


def test_default_start_position_earliest_replays_existing_events() -> None:
    client = testclient.TestClient(
        create_app(
            ReplayRailConfig(
                websocket_read_block_ms=100,
                websocket_batch_size=10,
                default_start_position="earliest",
            )
        )
    )
    client.post(
        "/events/orders",
        json={"type": "order.created", "payload": {"order_id": "ord_123"}},
    )

    with client.websocket_connect("/ws/orders") as websocket:
        event = websocket.receive_json()

    assert event["type"] == "order.created"
    assert event["payload"] == {"order_id": "ord_123"}
    assert event["event_id"]


def test_default_start_position_latest_sends_only_new_events() -> None:
    client = testclient.TestClient(
        create_app(
            ReplayRailConfig(
                websocket_read_block_ms=100,
                websocket_batch_size=10,
                default_start_position="latest",
            )
        )
    )
    client.post(
        "/events/orders",
        json={"type": "order.created", "payload": {"order_id": "old"}},
    )

    with client.websocket_connect("/ws/orders") as websocket:
        client.post(
            "/events/orders",
            json={"type": "order.ready", "payload": {"order_id": "new"}},
        )
        event = websocket.receive_json()

    assert event["type"] == "order.ready"
    assert event["payload"] == {"order_id": "new"}
    assert event["event_id"]


def test_event_to_dict_includes_event_id() -> None:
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

    data = event_to_dict(event)

    assert data["event_id"] == "evt_123"


# RFC 6455: a control frame carries at most 125 bytes, 2 of them the close code.
MAX_CLOSE_REASON_BYTES = 123


def assert_closed_with(exc_info: pytest.ExceptionInfo[Any], code: int) -> None:
    assert exc_info.value.code == code
    reason = exc_info.value.reason
    assert reason
    assert len(reason.encode("utf-8")) <= MAX_CLOSE_REASON_BYTES


def test_invalid_last_event_id_closes_with_4400() -> None:
    client = testclient.TestClient(create_app())

    with (
        client.websocket_connect("/ws/orders?last_event_id=not-a-cursor") as websocket,
        pytest.raises(fastapi.WebSocketDisconnect) as exc_info,
    ):
        websocket.receive_json()

    assert_closed_with(exc_info, 4400)


def test_invalid_channel_closes_with_4400() -> None:
    client = testclient.TestClient(create_app())

    with (
        client.websocket_connect("/ws/orders!") as websocket,
        pytest.raises(fastapi.WebSocketDisconnect) as exc_info,
    ):
        websocket.receive_json()

    assert_closed_with(exc_info, 4400)


def test_expired_last_event_id_closes_with_4410() -> None:
    client = testclient.TestClient(
        create_app(
            ReplayRailConfig(
                websocket_read_block_ms=100,
                websocket_batch_size=2,
                default_replay_limit=2,
                max_stream_length=2,
            )
        )
    )
    first = client.post("/events/orders", json={"type": "one", "payload": {}}).json()["id"]
    client.post("/events/orders", json={"type": "two", "payload": {}})
    client.post("/events/orders", json={"type": "three", "payload": {}})

    with (
        client.websocket_connect(f"/ws/orders?last_event_id={first}") as websocket,
        pytest.raises(fastapi.WebSocketDisconnect) as exc_info,
    ):
        websocket.receive_json()

    assert_closed_with(exc_info, 4410)


def test_control_messages_over_a_websocket_session() -> None:
    client = testclient.TestClient(create_app())

    with client.websocket_connect("/ws/orders?control=1") as websocket:
        first = websocket.receive_json()
        response = client.post(
            "/events/orders",
            json={"type": "order.created", "payload": {"order_id": "ord_123"}},
        )
        event = websocket.receive_json()

    assert first == {"control": "replay_complete", "cursor": "0-0"}
    assert event["id"] == response.json()["id"]


def test_authorize_hook_over_a_websocket_session() -> None:
    def token_matches(websocket: Any, channel: str) -> bool:
        del channel
        return websocket.query_params.get("token") == "valid-token"

    client = testclient.TestClient(create_app(authorize=token_matches))

    with (
        client.websocket_connect("/ws/orders?token=wrong-token") as websocket,
        pytest.raises(fastapi.WebSocketDisconnect) as exc_info,
    ):
        websocket.receive_json()
    with client.websocket_connect("/ws/orders?token=valid-token&last_event_id=0-0") as websocket:
        response = client.post("/events/orders", json={"type": "order.created", "payload": {}})
        event = websocket.receive_json()

    assert_closed_with(exc_info, 4403)
    assert event["id"] == response.json()["id"]


class RecordingObserver(ReplayRailObserver):
    def __init__(self) -> None:
        self.kinds: list[str] = []

    def published(self, published: Any) -> None:
        self.kinds.append("published")

    def subscribed(self, subscribed: Any) -> None:
        self.kinds.append("subscribed")

    def delivered(self, delivered: Any) -> None:
        self.kinds.append("delivered")

    def unsubscribed(self, unsubscribed: Any) -> None:
        self.kinds.append("unsubscribed")


def test_observer_over_a_websocket_session() -> None:
    observer = RecordingObserver()
    client = testclient.TestClient(create_app(observer=observer))

    with client.websocket_connect("/ws/orders") as websocket:
        client.post("/events/orders", json={"type": "order.created", "payload": {}})
        websocket.receive_json()

    # The publish can be recorded before or after "subscribed", so it is checked apart.
    assert observer.kinds.count("published") == 1
    assert [kind for kind in observer.kinds if kind != "published"] == [
        "subscribed",
        "delivered",
        "unsubscribed",
    ]
