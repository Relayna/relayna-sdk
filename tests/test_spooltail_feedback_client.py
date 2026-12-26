from __future__ import annotations

import asyncio
import json
from contextlib import AsyncExitStack, aclosing, asynccontextmanager
from http import HTTPStatus
from socket import socket as reserve_socket
from typing import Any

import pytest
from websockets.asyncio.server import ServerConnection, serve

from relayna.spooltail.feedback import (
    SpooltailFeedbackError,
    SpooltailFeedbackReceipt,
    SpooltailFeedbackSession,
    SpooltailFeedbackUncertain,
)

_TOPICS = {"task_topic": "tasks", "status_topic": "status", "feedback_topic": "feedback"}


@asynccontextmanager
async def _session(handler, **config):
    async with serve(handler, "127.0.0.1", 0) as broker:
        port = broker.sockets[0].getsockname()[1]
        async with SpooltailFeedbackSession(f"ws://127.0.0.1:{port}/ws", **_TOPICS, **config) as session:
            yield session


async def _progress(socket: ServerConnection, kind: str, task_id: str, **data: Any) -> None:
    await socket.send(json.dumps({"type": kind, "topic": "status", "task_id": task_id, "data": data}))


async def _reply(socket: ServerConnection, command: dict[str, Any], **reply: Any) -> None:
    await socket.send(
        json.dumps(
            {
                "topic": command["control_topic"],
                "task_id": command["task_id"],
                "feedback_id": command["feedback_id"],
            }
            | reply
        )
    )


@pytest.mark.asyncio
async def test_feedback_correlates_replies_without_advancing_progress() -> None:
    async def broker(socket: ServerConnection) -> None:
        assert socket.request.headers["Authorization"] == "Bearer test"
        subscribe = json.loads(await socket.recv())
        assert subscribe == {"op": "subscribe", "topic": "status", "task_id": "T1", "after": "E0"}
        await _progress(socket, "ready", "T1")
        commands = [json.loads(await socket.recv()), json.loads(await socket.recv())]
        assert {command["task_id"] for command in commands} == {"T1", "T2"}
        for command in commands:
            assert command == {
                "op": "send_control",
                "task_topic": "tasks",
                "status_topic": "status",
                "control_topic": "feedback",
                "task_id": command["task_id"],
                "feedback_id": "F1",
                "payload": {"glossary": {"book": "livre"}},
            }
        await _reply(socket, commands[0], type="control_accepted", topic="foreign", data={"offset": 9999})
        await _reply(socket, commands[0], type="control_accepted", task_id=[], data={"offset": 9999})
        await _progress(socket, "status", "T1", status="processing", event_id="E1")
        for command in reversed(commands):
            offset = {"T1": 1, "T2": 2}[command["task_id"]]
            await _reply(socket, command, type="control_accepted", data={"offset": offset, "partition": 2})
        await _progress(socket, "status", "T1", status="completed", event_id="E2")

    async with asyncio.timeout(3), _session(broker, headers={"Authorization": "Bearer test"}) as session:
        async with aclosing(session.watch("T1", after="E0")) as stream:
            assert (await anext(stream))["type"] == "ready"
            payload = {"glossary": {"book": "livre"}}
            replies = await asyncio.gather(
                session.send_feedback("T1", payload, feedback_id="F1"),
                session.send_feedback("T2", payload, feedback_id="F1"),
            )
            assert replies == [SpooltailFeedbackReceipt("T1", "F1", 1, 2), SpooltailFeedbackReceipt("T2", "F1", 2, 2)]
            assert [frame["data"]["event_id"] async for frame in stream] == ["E1", "E2"]


@pytest.mark.asyncio
async def test_feedback_reconnect_replays_original_id_and_resumes_status_cursor() -> None:
    original: dict[str, Any] | None = None
    connections = 0

    async def broker(socket: ServerConnection) -> None:
        nonlocal original, connections
        connections += 1
        if connections == 1:
            assert json.loads(await socket.recv())["after"] is None
            await _progress(socket, "ready", "T1")
            await _progress(socket, "status", "T1", status="processing", event_id="E1")
            original = json.loads(await socket.recv())
            await socket.close()
            return
        for _ in range(2):
            command = json.loads(await socket.recv())
            if command["op"] == "subscribe":
                assert command["after"] == "E1"
                await _progress(socket, "ready", "T1")
                await _progress(socket, "status", "T1", status="completed", event_id="E2")
            else:
                assert command == original
                await _reply(socket, command, type="control_accepted", data={"offset": 42})

    async with asyncio.timeout(3), _session(broker) as session, aclosing(session.watch("T1")) as stream:
        assert (await anext(stream))["type"] == "ready"
        assert (await anext(stream))["data"]["event_id"] == "E1"
        send = asyncio.create_task(session.send_feedback("T1", {"revision": 2}))
        assert (await anext(stream))["type"] == "ready"
        assert (await anext(stream))["data"]["event_id"] == "E2"
        receipt = await send
        assert original is not None and receipt.feedback_id == original["feedback_id"]
        assert receipt.offset == 42 and receipt.partition is None
        assert connections == 2


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [400, 403, 404, 409])
async def test_feedback_surfaces_correlated_rejection(status: int) -> None:
    async def broker(socket: ServerConnection) -> None:
        command = json.loads(await socket.recv())
        await _reply(socket, command, type="error", status=status, error="denied")

    async with asyncio.timeout(3), _session(broker) as session:
        with pytest.raises(SpooltailFeedbackError, match="denied") as caught:
            await session.send_feedback("task", {}, feedback_id="feedback")
        assert (caught.value.status, caught.value.task_id, caught.value.feedback_id) == (status, "task", "feedback")


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [429, 503])
async def test_feedback_exhausts_retry_budget_and_exposes_uncertain_delivery(status: int) -> None:
    commands: list[dict[str, Any]] = []

    async def broker(socket: ServerConnection) -> None:
        async for raw in socket:
            command = json.loads(raw)
            commands.append(command)
            await _reply(socket, command, type="error", status=status)

    async with asyncio.timeout(3), _session(broker, max_retries=1) as session:
        with pytest.raises(SpooltailFeedbackUncertain) as caught:
            await session.send_feedback("task", {"input": True})
        assert len(commands) == 2 and commands[0] == commands[1]
        assert caught.value.status == status and caught.value.feedback_id == commands[0]["feedback_id"]


@pytest.mark.asyncio
async def test_pending_feedback_is_bounded_and_cleared_on_session_exit() -> None:
    received = asyncio.Event()

    async def broker(socket: ServerConnection) -> None:
        await socket.recv()
        received.set()
        await socket.wait_closed()

    async with asyncio.timeout(3):
        async with _session(broker, max_pending=1) as session:
            first = asyncio.create_task(session.send_feedback("task", {}, feedback_id="first"))
            await received.wait()
            with pytest.raises(SpooltailFeedbackError, match="already in flight") as duplicate:
                await session.send_feedback("task", {}, feedback_id="first")
            assert duplicate.value.status == 409
            with pytest.raises(SpooltailFeedbackError, match="Too many pending") as excess:
                await session.send_feedback("task", {}, feedback_id="second")
            assert excess.value.status == 429
        with pytest.raises(SpooltailFeedbackUncertain) as unresolved:
            await first
        assert unresolved.value.feedback_id == "first"
        with pytest.raises(RuntimeError, match="already been opened"):
            async with session:
                pass


def _expire_first_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    # Advance this test's loop only after the broker has received the request.
    # The handshake and the retry still get the full reply timeout.
    loop = asyncio.get_running_loop()
    clock = loop.time
    monkeypatch.setattr(loop, "time", lambda: clock() + 2)


@pytest.mark.asyncio
async def test_feedback_reports_connection_timeouts_and_does_not_reuse_a_late_reply(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = 0

    async def broker(socket: ServerConnection) -> None:
        nonlocal calls
        calls += 1
        command = json.loads(await socket.recv())
        if calls == 1:
            _expire_first_reply(monkeypatch)
            await socket.wait_closed()
        else:
            await _reply(socket, command, type="control_accepted", data={"offset": 8})

    async with asyncio.timeout(6), _session(broker, reply_timeout=1) as session:
        receipt = await session.send_feedback("task", {}, feedback_id="F1")
        assert calls == 2 and receipt == SpooltailFeedbackReceipt("task", "F1", 8)


@pytest.mark.asyncio
async def test_cancelled_send_closes_connection_before_feedback_id_can_be_reused() -> None:
    first_received = asyncio.Event()
    connections = 0

    async def broker(socket: ServerConnection) -> None:
        nonlocal connections
        connections += 1
        command = json.loads(await socket.recv())
        if connections == 1:
            first_received.set()
            await socket.wait_closed()
        else:
            assert command["payload"] == {"changed": True}
            await _reply(socket, command, type="error", status=409, error="conflicting payload")

    async with asyncio.timeout(3), _session(broker) as session:
        first = asyncio.create_task(session.send_feedback("task", {}, feedback_id="F1"))
        await first_received.wait()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        with pytest.raises(SpooltailFeedbackError, match="conflicting payload"):
            await session.send_feedback("task", {"changed": True}, feedback_id="F1")
        assert connections == 2


@pytest.mark.asyncio
async def test_watch_exposes_terminal_cursor_gap() -> None:
    async def broker(socket: ServerConnection) -> None:
        assert json.loads(await socket.recv())["after"] == "expired"
        await _progress(socket, "gap", "T1", earliest_event_id="E1")

    async with asyncio.timeout(3), _session(broker) as session:
        assert [frame async for frame in session.watch("T1", after="expired")] == [
            {"type": "gap", "topic": "status", "task_id": "T1", "data": {"earliest_event_id": "E1"}}
        ]


@pytest.mark.asyncio
async def test_watch_waits_for_ready_ignores_stale_status_and_bounds_reconnects() -> None:
    async def broker(socket: ServerConnection) -> None:
        await socket.recv()
        await _progress(socket, "status", "T1", event_id="stale")
        await _progress(socket, "ready", "T1")
        await socket.close(code=1012)

    async with asyncio.timeout(3), _session(broker, max_retries=0) as session, aclosing(session.watch("T1")) as stream:
        assert (await anext(stream))["type"] == "ready"
        with pytest.raises(SpooltailFeedbackError, match="progress connection was lost") as caught:
            await anext(stream)
        assert caught.value.task_id == "T1"


@pytest.mark.asyncio
async def test_watch_reconnects_when_subscribe_receives_no_reply(monkeypatch: pytest.MonkeyPatch) -> None:
    connections = 0

    async def broker(socket: ServerConnection) -> None:
        nonlocal connections
        connections += 1
        await socket.recv()
        if connections == 1:
            _expire_first_reply(monkeypatch)
            await socket.wait_closed()
        else:
            await _progress(socket, "error", "T1", error="stream unavailable")

    async with asyncio.timeout(6), _session(broker, reply_timeout=1, max_retries=1) as session:
        assert [frame["data"] async for frame in session.watch("T1")] == [{"error": "stream unavailable"}]
        assert connections == 2


@pytest.mark.asyncio
async def test_watch_retries_a_temporary_upgrade_failure_and_resumes_from_the_same_cursor() -> None:
    connections = 0

    def upgrade(socket: ServerConnection, _request):
        nonlocal connections
        connections += 1
        if connections == 2:
            return socket.respond(HTTPStatus.SERVICE_UNAVAILABLE, "Try again")
        return None

    async def broker(socket: ServerConnection) -> None:
        command = json.loads(await socket.recv())
        await _progress(socket, "ready", "T1")
        if connections == 1:
            assert command["after"] is None
            await _progress(socket, "status", "T1", status="processing", event_id="E1")
            await socket.close()
        else:
            assert command["after"] == "E1"
            await _progress(socket, "status", "T1", status="completed", event_id="E2")

    async with asyncio.timeout(3), serve(broker, "127.0.0.1", 0, process_request=upgrade) as server:
        port = server.sockets[0].getsockname()[1]
        async with SpooltailFeedbackSession(f"ws://127.0.0.1:{port}/ws", **_TOPICS) as session:
            frames = [frame async for frame in session.watch("T1")]
        assert [frame["data"].get("event_id") for frame in frames] == [None, "E1", None, "E2"]
        assert connections == 3


@pytest.mark.asyncio
async def test_watch_rejects_invalid_status_data() -> None:
    async def broker(socket: ServerConnection) -> None:
        await socket.recv()
        await socket.send('{"type":"status","topic":"status","task_id":"T1","data":[]}')

    async with asyncio.timeout(3), _session(broker) as session:
        with pytest.raises(SpooltailFeedbackError, match="invalid status data"):
            await anext(session.watch("T1"))


@pytest.mark.asyncio
async def test_watch_surfaces_gateway_scope_denial() -> None:
    async def broker(socket: ServerConnection) -> None:
        await socket.recv()
        await socket.send('{"type":"error","error":"Outside the authorized task scope","status":403}')

    async with asyncio.timeout(3), _session(broker) as session:
        with pytest.raises(SpooltailFeedbackError, match="authorized task scope") as caught:
            await anext(session.watch("T1"))
        assert caught.value.status == 403


@pytest.mark.asyncio
async def test_watch_does_not_exceed_broker_subscription_limit() -> None:
    async def broker(socket: ServerConnection) -> None:
        async for raw in socket:
            command = json.loads(raw)
            if command["op"] == "subscribe":
                await _progress(socket, "ready", command["task_id"])

    async with asyncio.timeout(3), _session(broker) as session, AsyncExitStack() as watches:
        for index in range(32):
            stream = await watches.enter_async_context(aclosing(session.watch(f"task-{index}")))
            assert (await anext(stream))["type"] == "ready"
        with pytest.raises(ValueError, match="32 status watches"):
            await anext(session.watch("extra"))


@pytest.mark.asyncio
async def test_watch_buffer_overflow_preserves_receipts_and_unsubscribes() -> None:
    fill_buffer = asyncio.Event()
    unsubscribed = asyncio.Event()

    async def broker(socket: ServerConnection) -> None:
        assert json.loads(await socket.recv())["op"] == "subscribe"
        await _progress(socket, "ready", "T1")
        await fill_buffer.wait()
        for event_id in ("E1", "E2", "E3"):
            await _progress(socket, "status", "T1", status="processing", event_id=event_id)
        command = json.loads(await socket.recv())
        await _reply(socket, command, type="control_accepted", data={"offset": 42})
        assert json.loads(await socket.recv()) == {"op": "unsubscribe", "topic": "status", "task_id": "T1"}
        unsubscribed.set()

    async with (
        asyncio.timeout(3),
        _session(broker, status_buffer=1) as session,
        aclosing(session.watch("T1")) as stream,
    ):
        assert (await anext(stream))["type"] == "ready"
        with pytest.raises(ValueError, match="already has a watch"):
            await anext(session.watch("T1"))
        fill_buffer.set()
        assert (await session.send_feedback("T1", {})).offset == 42
        assert (await anext(stream))["data"]["event_id"] == "E1"
        with pytest.raises(SpooltailFeedbackError, match="buffer is full") as caught:
            await anext(stream)
        assert caught.value.status == 429
        await unsubscribed.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [HTTPStatus.FORBIDDEN, HTTPStatus.SERVICE_UNAVAILABLE])
async def test_feedback_surfaces_websocket_upgrade_policy(status: HTTPStatus) -> None:
    async def broker(_socket: ServerConnection) -> None:
        pytest.fail("The broker allowed an unauthorized upgrade")

    async with serve(
        broker, "127.0.0.1", 0, process_request=lambda socket, _: socket.respond(status, "Denied")
    ) as server:
        port = server.sockets[0].getsockname()[1]
        async with SpooltailFeedbackSession(
            f"ws://127.0.0.1:{port}/ws", **_TOPICS, max_retries=0, reply_timeout=0.25
        ) as session:
            with pytest.raises(SpooltailFeedbackError, match="upgrade was rejected") as caught:
                await session.send_feedback("task", {}, feedback_id="feedback")
            assert type(caught.value) is SpooltailFeedbackError
            assert (caught.value.status, caught.value.feedback_id) == (status, "feedback")
            if status == HTTPStatus.FORBIDDEN:
                with pytest.raises(SpooltailFeedbackError) as watch_error:
                    await anext(session.watch("task"))
                assert watch_error.value.status == 403


@pytest.mark.asyncio
async def test_feedback_never_follows_websocket_redirects_with_caller_headers() -> None:
    redirected = asyncio.Event()

    async def broker(socket: ServerConnection) -> None:
        redirected.set()
        await socket.wait_closed()

    async with asyncio.timeout(3), serve(broker, "127.0.0.1", 0) as destination:
        destination_port = destination.sockets[0].getsockname()[1]

        def redirect(socket: ServerConnection, request):
            assert request.headers["X-Service-Token"] == "test-token"
            response = socket.respond(HTTPStatus.TEMPORARY_REDIRECT, "Redirect")
            response.headers["Location"] = f"ws://127.0.0.1:{destination_port}/ws"
            return response

        async with serve(broker, "127.0.0.1", 0, process_request=redirect) as origin:
            origin_port = origin.sockets[0].getsockname()[1]
            async with SpooltailFeedbackSession(
                f"ws://127.0.0.1:{origin_port}/ws", **_TOPICS, headers={"X-Service-Token": "test-token"}
            ) as session:
                with pytest.raises(SpooltailFeedbackError, match="upgrade was rejected") as caught:
                    await session.send_feedback("task", {})
                assert caught.value.status == HTTPStatus.TEMPORARY_REDIRECT
        assert not redirected.is_set()


@pytest.mark.parametrize(
    ("url", "changes", "message"),
    [
        ("https://broker/ws", {}, "ws:// or wss://"),
        ("wss://broker/ws", {"task_topic": "status"}, "distinct"),
        ("wss://broker/ws", {"task_topic": "broken\n"}, "identifiers"),
        ("wss://broker/ws", {"max_retries": -1}, "session limits"),
        ("wss://broker/ws", {"reply_timeout": float("nan")}, "session limits"),
    ],
)
def test_invalid_feedback_session_configuration(url: str, changes: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        SpooltailFeedbackSession(url, **(_TOPICS | changes))


@pytest.mark.asyncio
async def test_failure_to_connect_never_reports_feedback_as_uncertain() -> None:
    with reserve_socket() as reserved:
        reserved.bind(("127.0.0.1", 0))
        port = reserved.getsockname()[1]
        async with SpooltailFeedbackSession(
            f"ws://127.0.0.1:{port}/ws", **_TOPICS, max_retries=0, reply_timeout=0.25
        ) as session:
            with pytest.raises(SpooltailFeedbackError) as caught:
                await session.send_feedback("task", {}, feedback_id="feedback")
            assert type(caught.value) is SpooltailFeedbackError
            assert (caught.value.status, caught.value.feedback_id) == (503, "feedback")


@pytest.mark.asyncio
async def test_feedback_validates_identifier_and_encoded_message_before_writing() -> None:
    session = SpooltailFeedbackSession("wss://broker/ws", **_TOPICS)
    with pytest.raises(RuntimeError, match="as an async context manager"):
        await session.send_feedback("task", {})
    async with session:
        with pytest.raises(ValueError, match="JSON object"):
            await session.send_feedback("task", [])
        with pytest.raises(ValueError, match="identifiers"):
            await session.send_feedback("task", {}, feedback_id="")
        with pytest.raises(ValueError, match="identifiers"):
            await session.send_feedback("é" * 129, {})
        with pytest.raises(ValueError, match="8192 UTF-8 bytes"):
            await session.send_feedback("task", {"text": "é" * 4096}, feedback_id="feedback")
        with pytest.raises(ValueError, match="JSON compliant"):
            await session.send_feedback("task", {"value": float("nan")})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("message", "expected"),
    [
        ("<bad json>", "malformed WebSocket frame"),
        ('["not an object"]', "invalid WebSocket frame"),
        ('{"type":"error","error":"missing field topic"}', "missing field topic"),
        ({"type": "control_accepted", "data": []}, "invalid feedback receipt"),
        ({"type": "control_accepted", "data": {"offset": True}}, "invalid feedback position"),
        ({"type": "error", "status": "error"}, "invalid feedback error"),
    ],
)
async def test_feedback_rejects_malformed_or_unsupported_broker_replies(message: str | dict, expected: str) -> None:
    async def broker(socket: ServerConnection) -> None:
        command = json.loads(await socket.recv())
        if isinstance(message, str):
            await socket.send(message)
        else:
            await _reply(socket, command, **message)

    async with asyncio.timeout(3), _session(broker) as session:
        with pytest.raises(SpooltailFeedbackError, match=expected) as caught:
            await session.send_feedback("task", {}, feedback_id="feedback")
        assert caught.value.status == 502 and caught.value.feedback_id == "feedback"
