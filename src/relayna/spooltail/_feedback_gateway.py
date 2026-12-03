from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable
from contextlib import suppress
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from .feedback import _connect_without_redirects

if TYPE_CHECKING:
    from websockets.asyncio.client import ClientConnection

_FeedbackAuthorization = Callable[[WebSocket, str], Awaitable[bool]]
_COMMAND_LIMIT = 8192


def _is_websocket_url(url: str) -> bool:
    try:
        parts = urlsplit(url)
        port = parts.port
    except ValueError:
        return False
    return (
        parts.scheme in {"ws", "wss"}
        and bool(parts.hostname)
        and port != 0
        and parts.username is None
        and not parts.fragment
    )


def _register_feedback_gateway(
    router: APIRouter,
    url: str,
    task_topic: str,
    status_topic: str,
    feedback_topic: str,
    authorize: _FeedbackAuthorization,
) -> None:
    @router.websocket("/tasks/{task_id}/feedback/ws")
    async def feedback_socket(websocket: WebSocket, task_id: str) -> None:
        if not _same_origin(websocket) or not await authorize(websocket, task_id):
            await websocket.close(code=1008)
            return

        from websockets.exceptions import ConnectionClosed, InvalidHandshake

        await websocket.accept()
        try:
            # This hop uses a server-owned endpoint. The browser Origin/Host check is applied above.
            async with _connect_without_redirects(
                url, open_timeout=5, close_timeout=1, max_size=2**21, proxy=None
            ) as upstream:
                await _relay_feedback(websocket, upstream, task_id, task_topic, status_topic, feedback_topic)
        except WebSocketDisconnect:
            return
        except (ConnectionClosed, InvalidHandshake, OSError, TimeoutError):
            with suppress(WebSocketDisconnect, RuntimeError):
                await websocket.close(code=1013)


def _same_origin(websocket: WebSocket) -> bool:
    origins = websocket.headers.getlist("origin")
    if not origins:
        return True
    hosts = websocket.headers.getlist("host")
    if len(origins) != 1 or len(hosts) != 1:
        return False
    try:
        origin = urlsplit(origins[0])
        return (
            origin.scheme in {"http", "https"}
            and bool(origin.hostname)
            and origin.username is None
            and not (origin.path or origin.query or origin.fragment)
            and origin.netloc.lower() == hosts[0].lower()
        )
    except ValueError:
        return False


async def _relay_feedback(
    websocket: WebSocket,
    upstream: ClientConnection,
    task_id: str,
    task_topic: str,
    status_topic: str,
    feedback_topic: str,
) -> None:
    outgoing = asyncio.Lock()

    async def forward_commands() -> None:
        while True:
            message = await websocket.receive()
            if message["type"] == "websocket.disconnect":
                raise WebSocketDisconnect(message["code"])
            raw = message.get("text")
            if raw is not None and len(raw.encode()) > _COMMAND_LIMIT:
                async with outgoing:
                    await websocket.close(code=1009)
                return
            command, error = _feedback_command(raw, task_id, task_topic, status_topic, feedback_topic)
            if error is not None:
                async with outgoing:
                    await websocket.send_json(error)
            else:
                assert command is not None
                await upstream.send(command)

    async def forward_replies() -> None:
        while True:
            reply = await upstream.recv(decode=True)
            async with outgoing:
                await websocket.send_text(reply)

    active = (asyncio.create_task(forward_commands()), asyncio.create_task(forward_replies()))
    try:
        done, _ = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
        for task in done:
            await task
    finally:
        for task in active:
            task.cancel()
        await asyncio.gather(*active, return_exceptions=True)


def _feedback_command(
    raw: str | None, task_id: str, task_topic: str, status_topic: str, feedback_topic: str
) -> tuple[str | None, dict[str, Any] | None]:
    try:
        command = json.loads(raw) if raw is not None else None
    except (ValueError, RecursionError):
        command = None
    if not isinstance(command, dict):
        return None, {"type": "error", "status": 400, "error": "Expected a JSON command"}

    operation = command.get("op")
    expected_topics = {"topic": status_topic}
    optional = {}
    if operation == "send_control":
        expected_topics = {"task_topic": task_topic, "status_topic": status_topic, "control_topic": feedback_topic}
        optional = {"feedback_id": command.get("feedback_id"), "payload": command.get("payload")}
    elif operation == "subscribe":
        optional = {"after": command.get("after")}
    elif operation not in ("subscribe", "unsubscribe"):
        return None, {"type": "error", "status": 400, "error": "Unsupported feedback command"}

    if command.get("task_id") != task_id or any(command.get(key) != topic for key, topic in expected_topics.items()):
        error = {"type": "error", "status": 403, "error": "Command is outside the authorized task or service"}
        if operation == "send_control":
            for field, key in (("topic", "control_topic"), ("task_id", "task_id"), ("feedback_id", "feedback_id")):
                value = command.get(key)
                if isinstance(value, str):
                    error[field] = value
        return None, error
    try:
        forwarded = json.dumps(
            {"op": operation, "task_id": task_id, **expected_topics, **optional},
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        if len(forwarded.encode()) <= _COMMAND_LIMIT:
            return forwarded, None
    except (ValueError, RecursionError):
        pass
    return None, {"type": "error", "status": 400, "error": "Invalid feedback command"}
