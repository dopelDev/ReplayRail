"""Smoke test for examples/fastapi_app.py against the Redis in REDIS_URL.

The event is published before the WebSocket connects and replayed with last_event_id=0-0,
so the test does not depend on when the live subscription starts.
"""

from __future__ import annotations

import importlib
import os
from uuid import uuid4

import pytest

testclient = pytest.importorskip("fastapi.testclient")
pytest.importorskip("redis")


@pytest.mark.filterwarnings("error:on_event is deprecated")
def test_example_app_publishes_and_replays_over_websocket() -> None:
    if not os.getenv("REDIS_URL"):
        pytest.skip("REDIS_URL not set")
    example = importlib.import_module("examples.fastapi_app")
    channel = f"example:{uuid4().hex}"

    with testclient.TestClient(example.app) as client:
        response = client.post(
            f"/events/{channel}",
            json={"type": "order.created", "payload": {"order_id": "ord_123"}},
        )
        with client.websocket_connect(f"/ws/{channel}?last_event_id=0-0") as websocket:
            event = websocket.receive_json()

    assert response.status_code == 200
    assert response.json()["event"]["id"] == event["id"]
    assert event["type"] == "order.created"
    assert event["payload"] == {"order_id": "ord_123"}
