from __future__ import annotations

import json
import sys
from threading import Thread
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI, WebSocket
from fastapi.testclient import TestClient
from httpx import AsyncClient, Headers, HTTPStatusError, MockTransport, Response
from starlette.websockets import WebSocketDisconnect
from websockets.sync.server import serve

from relayna.spooltail import (
    SpooltailFeedbackError,
    SpooltailFeedbackUncertain,
    create_spooltail_status_router,
    request_spooltail_cancellation,
)


class _RpcError(Exception):
    def code(self):
        return self.args[0]


class _Conflict(Exception):
    pass


@pytest.fixture
def native_errors(monkeypatch):
    codes = SimpleNamespace(
        UNIMPLEMENTED="unimplemented", NOT_FOUND="not-found", INVALID_ARGUMENT="invalid", UNAVAILABLE="unavailable"
    )
    monkeypatch.setitem(sys.modules, "grpc", SimpleNamespace(StatusCode=codes))
    monkeypatch.setitem(sys.modules, "grpc.aio", SimpleNamespace(AioRpcError=_RpcError))
    monkeypatch.setitem(sys.modules, "relayna_spooltail", SimpleNamespace(ConflictError=_Conflict))


def _app(client=None, **options):
    app = FastAPI()
    app.include_router(
        create_spooltail_status_router(
            get_client=lambda: client,
            task_topic="work",
            status_topic="status",
            cancel_topic="cancelled",
            service="service",
            **options,
        )
    )
    return app


@pytest.mark.parametrize(
    ("options", "message"),
    [
        ({"cancel_modes": ("hard",)}, "include graceful"),
        ({"cancel_modes": ("graceful", "graceful")}, "distinct"),
        ({"cancel_modes": ("graceful", "unknown")}, "Unknown"),
        ({"cancel_modes": ("graceful", "hard")}, "topic and broker WebSocket"),
        ({"spooltail_ws_url": "https://broker"}, "ws:// or wss://"),
        ({"spooltail_ws_url": "ws://broker:bad-port"}, "ws:// or wss://"),
        ({"feedback_topic": "cancelled"}, "distinct feedback"),
        ({"feedback_topic": "feedback"}, "authorization policy"),
        ({"authorize_feedback": AsyncMock()}, "requires a feedback topic"),
    ],
)
def test_spooltail_control_configuration(options, message):
    with pytest.raises(ValueError, match=message):
        _app(**options)


class _AtomicClient:
    def __init__(self):
        self.request = AsyncMock()
        self.latest = AsyncMock(return_value=None)
        self.publish = AsyncMock()

    async def request_cancellation(self, *args, **kwargs):
        await self.request(*args, **kwargs)


def test_graceful_cancellation_uses_atomic_request_or_preserves_legacy_broker(native_errors):
    broker = _AtomicClient()
    with TestClient(_app(broker)) as http:
        assert http.post("/tasks/t/cancel").status_code == 202
        broker.request.assert_awaited_once_with("work", "t", status_topic="status", cancel_topic="cancelled")
        broker.latest.assert_awaited_once_with("status", "t")
        for error, code in (
            (_RpcError("not-found"), 404),
            (_RpcError("invalid"), 422),
            (_RpcError("unavailable"), 503),
            (_Conflict(), 409),
        ):
            broker.request.side_effect = error
            assert http.post("/tasks/t/cancel", json={"mode": "graceful"}).status_code == code
        broker.request.side_effect = _RpcError("unimplemented")
        broker.latest.side_effect = [None, SimpleNamespace(event={"task_id": "t"})]
        assert http.post("/tasks/t/cancel").status_code == 202
        broker.publish.assert_awaited_once_with("cancelled", {"task_id": "t", "event_id": "cancel"})
        unsupported = http.post("/tasks/t/cancel", json={"mode": "hard"})
        assert unsupported.status_code == 422 and "not supported" in unsupported.json()["detail"]
        broker.latest.side_effect = _RpcError("invalid")
        assert http.post("/tasks/t/cancel").status_code == 422


def test_cancellation_modes_persist_stable_request_and_expose_failures(monkeypatch, native_errors):
    send = AsyncMock()
    context = AsyncMock()
    context.__aenter__.return_value.send_feedback = send
    session = Mock(return_value=context)
    monkeypatch.setattr("relayna.spooltail._cancellation.SpooltailFeedbackSession", session)
    native = AsyncMock()
    native.latest.return_value = None
    app = _app(native, cancel_modes=("graceful", "hard", "auto"), spooltail_ws_url="ws://broker/ws")

    with TestClient(app) as http:
        assert http.get("/relayna/capabilities").json()["feature_flags"][-3:] == [
            "spooltail.cancel.graceful.v1",
            "spooltail.cancel.hard.v1",
            "spooltail.cancel.auto.v1",
        ]
        for mode in ("hard", "auto", "graceful"):
            kwargs = {} if mode == "graceful" else {"json": {"mode": mode}}
            response = http.post("/tasks/t/cancel", **kwargs)
            assert response.status_code == 202 and response.json() == {"task_id": "t"}
            send.assert_awaited_with("t", {"mode": mode}, feedback_id="cancel")
        session.assert_called_with(
            "ws://broker/ws", task_topic="work", status_topic="status", feedback_topic="cancelled"
        )
        for error, code in (
            (ValueError(), 422),
            (SpooltailFeedbackError(400, "bad task", feedback_id="cancel"), 422),
            (SpooltailFeedbackError(404, "unknown"), 404),
            (SpooltailFeedbackError(409, "conflict"), 409),
            (SpooltailFeedbackError(429, "busy"), 429),
            (SpooltailFeedbackError(502, "unsupported broker"), 503),
            (SpooltailFeedbackUncertain(task_id="t", feedback_id="cancel"), 503),
            (SpooltailFeedbackUncertain(task_id="t", feedback_id="cancel", status=429), 429),
        ):
            send.side_effect = error
            assert http.post("/tasks/t/cancel", json={"mode": "hard"}).status_code == code
        assert http.post("/tasks/t/cancel", json={"mode": "fast"}).status_code == 422

        send.side_effect = SpooltailFeedbackError(409, "conflict")
        native.latest.return_value = SimpleNamespace(event={"task_id": "t", "event_id": "cancel"})
        assert http.post("/tasks/t/cancel").status_code == 202
        native.latest.return_value = None
        assert http.post("/tasks/t/cancel").status_code == 409
        native.latest.side_effect = _RpcError("unavailable")
        assert http.post("/tasks/t/cancel").status_code == 503


@pytest.mark.asyncio
async def test_sdk_cancellation_client_uses_service_endpoint_and_surfaces_rejection():
    def handle(request):
        assert request.method == "POST" and request.url.path == "/service/tasks/my-task/cancel"
        if not request.content:
            return Response(202)
        mode = json.loads(request.content)["mode"]
        return Response(202 if mode == "auto" else 422, json={"detail": "Unsupported cancellation mode"})

    async with AsyncClient(transport=MockTransport(handle), base_url="https://example.test/service") as client:
        await request_spooltail_cancellation(client, "my-task")
        await request_spooltail_cancellation(client, "my-task", mode="auto")
        with pytest.raises(HTTPStatusError) as rejected:
            await request_spooltail_cancellation(client, "my-task", mode="hard")
        assert rejected.value.response.status_code == 422
        with pytest.raises(ValueError, match="Invalid Spooltail task ID"):
            await request_spooltail_cancellation(client, "../my-task", mode="hard")


@pytest.fixture
def websocket_broker():
    def handle(socket):
        for raw in socket:
            frame = json.loads(raw)
            socket.send(json.dumps(frame))

    with serve(handle, "127.0.0.1", 0) as broker:
        thread = Thread(target=broker.serve_forever)
        thread.start()
        try:
            yield f"ws://127.0.0.1:{broker.socket.getsockname()[1]}/ws"
        finally:
            broker.shutdown()
            thread.join(timeout=5)


async def _authorize(socket: WebSocket, task_id: str) -> bool:
    return socket.headers.get("authorization") == "Bearer tenant-a" and task_id == "tenant-a-task"


_PATH = "/tasks/tenant-a-task/feedback/ws"
_AUTH = {"authorization": "Bearer tenant-a"}


def test_feedback_gateway_enforces_task_and_browser_origin_before_connecting(websocket_broker):
    with TestClient(
        _app(spooltail_ws_url=websocket_broker, feedback_topic="feedback", authorize_feedback=_authorize)
    ) as http:
        assert "spooltail.feedback.v1" in http.get("/relayna/capabilities").json()["feature_flags"]
        for path, headers in (
            (_PATH, {}),
            ("/tasks/tenant-b-task/feedback/ws", _AUTH),
            (_PATH, _AUTH | {"origin": "https://foreign.test"}),
            (_PATH, _AUTH | {"origin": "http://[invalid"}),
            (_PATH, Headers(list(_AUTH.items()) + [("origin", "http://testserver"), ("origin", "http://testserver")])),
        ):
            with pytest.raises(WebSocketDisconnect) as closed, http.websocket_connect(path, headers=headers):
                pytest.fail("unauthorized WebSocket connected")
            assert closed.value.code == 1008


def test_feedback_gateway_forwards_only_authorized_task_and_topics(websocket_broker):
    command = {
        "op": "send_control",
        "task_id": "tenant-a-task",
        "task_topic": "work",
        "status_topic": "status",
        "control_topic": "feedback",
        "feedback_id": "feedback-1",
        "payload": {"number": 3},
    }
    app = _app(spooltail_ws_url=websocket_broker, feedback_topic="feedback", authorize_feedback=_authorize)
    with TestClient(app) as http, http.websocket_connect(_PATH, headers=_AUTH | {"origin": "http://testserver"}) as ws:
        ws.send_bytes(b"binary")
        assert ws.receive_json()["status"] == 400
        for invalid in ("not JSON", '{"op":"publish"}', json.dumps(command | {"payload": {"number": float("nan")}})):
            ws.send_text(invalid)
            assert ws.receive_json()["status"] == 400
        for invalid in (command | {"task_id": "tenant-b-task"}, command | {"control_topic": "cancelled"}):
            ws.send_json(invalid)
            reply = ws.receive_json()
            assert (reply["status"], reply["topic"], reply["task_id"], reply["feedback_id"]) == (
                403,
                invalid["control_topic"],
                invalid["task_id"],
                invalid["feedback_id"],
            )
        ws.send_json({"op": "subscribe", "topic": "different", "task_id": "tenant-a-task"})
        assert ws.receive_json()["status"] == 403
        frames = [
            command,
            {"op": "subscribe", "topic": "status", "task_id": "tenant-a-task", "after": "last-status"},
            {"op": "unsubscribe", "topic": "status", "task_id": "tenant-a-task"},
        ]
        for frame in frames:
            ws.send_json(frame | {"unused": "ignored"})
            assert ws.receive_json() == frame
        ws.send_text("é" * 4097)
        with pytest.raises(WebSocketDisconnect) as closed:
            ws.receive_json()
        assert closed.value.code == 1009


def test_feedback_gateway_closes_when_broker_connection_fails():
    def handle(socket):
        socket.close()

    with serve(handle, "127.0.0.1", 0) as closing_broker:
        thread = Thread(target=closing_broker.serve_forever)
        thread.start()
        try:
            app = _app(
                spooltail_ws_url=f"ws://127.0.0.1:{closing_broker.socket.getsockname()[1]}/ws",
                feedback_topic="feedback",
                authorize_feedback=_authorize,
            )
            with TestClient(app) as http, http.websocket_connect(_PATH, headers=_AUTH) as socket:
                with pytest.raises(WebSocketDisconnect) as closed:
                    socket.receive_json()
                assert closed.value.code == 1013
        finally:
            closing_broker.shutdown()
            thread.join(timeout=5)
