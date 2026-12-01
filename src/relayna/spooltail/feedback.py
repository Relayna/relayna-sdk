"""WebSocket client for Spooltail task progress and durable feedback requests."""

from __future__ import annotations

import asyncio
import json
from collections import deque
from collections.abc import AsyncGenerator, Mapping
from contextlib import aclosing, suppress
from dataclasses import dataclass, field
from math import isfinite
from typing import TYPE_CHECKING, Any, Self
from unicodedata import category
from urllib.parse import urlsplit
from uuid import uuid4

if TYPE_CHECKING:
    from websockets.asyncio.client import ClientConnection, connect

_MAX_COMMAND_BYTES = 8192
_MAX_SUBSCRIPTIONS = 32
_RETRYABLE_STATUS = frozenset({429, 500, 502, 503, 504})
_TERMINAL_STATUS = frozenset({"completed", "failed", "cancelled"})


@dataclass(frozen=True, slots=True)
class SpooltailFeedbackReceipt:
    """Position of feedback committed to the broker's journal."""

    task_id: str
    feedback_id: str
    offset: int
    partition: int | None = None


class SpooltailFeedbackError(Exception):
    """A broker, gateway, or local session error with an HTTP-style status."""

    def __init__(
        self, status: int, message: str, *, task_id: str | None = None, feedback_id: str | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.task_id = task_id
        self.feedback_id = feedback_id


class SpooltailFeedbackUncertain(SpooltailFeedbackError):
    """Feedback may be committed. Retry with the original ID and payload."""

    def __init__(self, *, task_id: str, feedback_id: str, status: int = 503) -> None:
        super().__init__(
            status, "Spooltail could not confirm feedback delivery", task_id=task_id, feedback_id=feedback_id
        )


class _ConnectionLost(Exception):
    pass


class _ProtocolError(SpooltailFeedbackError):
    def __init__(self, message: str) -> None:
        super().__init__(502, message)


@dataclass
class _Watch:
    frames: deque[dict[str, Any]] = field(default_factory=deque)
    available: asyncio.Event = field(default_factory=asyncio.Event)
    ready: bool = False
    overflow: bool = False

    def receive(self, frame: dict[str, Any], limit: int) -> None:
        kind = frame["type"]
        # A previous unsubscribe can leave deliveries in flight on this socket.
        if not self.ready and kind == "status":
            return
        self.ready |= kind == "ready"
        if len(self.frames) == limit:
            self.overflow = True
        if not self.overflow:
            self.frames.append(frame)
        self.available.set()


@dataclass
class _Connection:
    socket: ClientConnection
    pending: dict[tuple[str, str, str], asyncio.Future[dict[str, Any] | Exception]] = field(default_factory=dict)
    watches: dict[str, _Watch] = field(default_factory=dict)
    reader: asyncio.Task[None] | None = None
    failure: Exception | None = None

    def fail(self, failure: Exception) -> None:
        if self.failure is None:
            self.failure = failure
            for pending in self.pending.values():
                if not pending.done():
                    pending.set_result(failure)
            for watch in self.watches.values():
                watch.available.set()


class SpooltailFeedbackSession:
    """Multiplex progress and feedback on one WebSocket connection.

    Use a trusted broker URL or an authenticated gateway. Topic names supplied
    to the client do not grant access. A gateway must enforce access to tasks.
    """

    def __init__(
        self,
        url: str,
        *,
        task_topic: str,
        status_topic: str,
        feedback_topic: str,
        headers: Mapping[str, str] | None = None,
        max_retries: int = 2,
        reply_timeout: float = 10,
        status_buffer: int = 16,
        max_pending: int = 16,
    ) -> None:
        endpoint = urlsplit(url)
        if endpoint.scheme not in {"ws", "wss"} or not endpoint.hostname or endpoint.fragment:
            raise ValueError("Spooltail feedback requires a ws:// or wss:// endpoint")
        topics = {task_topic, status_topic, feedback_topic}
        if len(topics) != 3:
            raise ValueError("Spooltail feedback requires distinct task, status, and feedback topics")
        for topic in topics:
            _validate_identifier(topic)
        if max_retries < 0 or not isfinite(reply_timeout) or reply_timeout <= 0 or status_buffer < 1 or max_pending < 1:
            raise ValueError("Invalid Spooltail feedback session limits")
        self._url = url
        self._topics = {"task_topic": task_topic, "status_topic": status_topic, "control_topic": feedback_topic}
        self._headers = dict(headers) if headers is not None else None
        self._max_retries = max_retries
        self._timeout = reply_timeout
        self._status_buffer = status_buffer
        self._max_pending = max_pending
        self._connection: _Connection | None = None
        self._connect_lock = asyncio.Lock()
        self._active: bool | None = None
        self._sending: set[tuple[str, str, str]] = set()
        self._watching: set[str] = set()

    async def __aenter__(self) -> Self:
        if self._active is not None:
            raise RuntimeError("The Spooltail feedback session has already been opened")
        self._active = True
        return self

    async def __aexit__(self, *_: object) -> None:
        self._active = False
        async with self._connect_lock:
            if self._connection is not None:
                await self._close(self._connection)
                self._connection = None

    async def send_feedback(
        self, task_id: str, payload: Mapping[str, Any], *, feedback_id: str | None = None
    ) -> SpooltailFeedbackReceipt:
        """Send a JSON object and wait for the broker to confirm durable storage."""
        self._require_open()
        _validate_identifier(task_id)
        feedback_id = uuid4().hex if feedback_id is None else feedback_id
        _validate_identifier(feedback_id)
        if not isinstance(payload, Mapping):
            raise ValueError("Spooltail feedback payload must be a JSON object")
        command = _encode(
            {
                "op": "send_control",
                **self._topics,
                "task_id": task_id,
                "feedback_id": feedback_id,
                "payload": dict(payload),
            }
        )
        key = (self._topics["control_topic"], task_id, feedback_id)
        if key in self._sending:
            raise SpooltailFeedbackError(
                409, "Feedback ID is already in flight", task_id=task_id, feedback_id=feedback_id
            )
        if len(self._sending) >= self._max_pending:
            raise SpooltailFeedbackError(
                429, "Too many pending feedback requests", task_id=task_id, feedback_id=feedback_id
            )

        self._sending.add(key)
        try:
            return await self._send_feedback(key, command)
        finally:
            self._sending.remove(key)

    async def _send_feedback(self, key: tuple[str, str, str], command: str) -> SpooltailFeedbackReceipt:
        _, task_id, feedback_id = key
        last_error = SpooltailFeedbackError(503, "Spooltail feedback connection is unavailable")
        attempted_send = False
        for attempt in range(self._max_retries + 1):
            connection = None
            try:
                connection = await self._get_connection()
                future = asyncio.get_running_loop().create_future()
                connection.pending[key] = future
                attempted_send = True
                async with asyncio.timeout(self._timeout):
                    await self._send(connection, command)
                    reply = await future
                if isinstance(reply, Exception):
                    raise reply
                if reply["type"] == "control_accepted":
                    return _receipt(reply, task_id, feedback_id)
                status = reply.get("status")
                if type(status) is not int or not 400 <= status < 600:
                    raise _ProtocolError("Spooltail returned an invalid feedback error")
                last_error = SpooltailFeedbackError(status, str(reply.get("error", "Spooltail rejected feedback")))
                if status not in _RETRYABLE_STATUS:
                    raise last_error
            except asyncio.CancelledError:
                if connection is not None:
                    # A later request must not receive a reply to this cancelled send.
                    await self._close(connection)
                raise
            except (_ConnectionLost, TimeoutError) as error:
                if connection is not None:
                    await self._close(connection)
                last_error = SpooltailFeedbackError(503, str(error) or "Spooltail feedback reply timed out")
            except SpooltailFeedbackError as error:
                if isinstance(error, _ProtocolError) or error.status not in _RETRYABLE_STATUS:
                    raise SpooltailFeedbackError(
                        error.status, str(error), task_id=task_id, feedback_id=feedback_id
                    ) from error
                last_error = error
            finally:
                if connection is not None:
                    connection.pending.pop(key, None)
            if not self._active:
                break
            if attempt < self._max_retries:
                await asyncio.sleep(_backoff(attempt))

        if attempted_send:
            raise SpooltailFeedbackUncertain(
                task_id=task_id, feedback_id=feedback_id, status=last_error.status
            ) from last_error
        raise SpooltailFeedbackError(
            last_error.status, str(last_error), task_id=task_id, feedback_id=feedback_id
        ) from last_error

    async def watch(self, task_id: str, *, after: str | None = None) -> AsyncGenerator[dict[str, Any]]:
        """Stream broker frames, reconnecting from the last status delivered to the caller."""
        self._require_open()
        _validate_identifier(task_id)
        if after is not None:
            _validate_identifier(after)
        if task_id in self._watching:
            raise ValueError("This session already has a watch for this task")
        if len(self._watching) >= _MAX_SUBSCRIPTIONS:
            raise ValueError("This session already has 32 status watches")
        self._watching.add(task_id)
        try:
            for attempt in range(self._max_retries + 1):
                connection = None
                try:
                    connection = await self._get_connection()
                    async with aclosing(self._watch_connection(connection, task_id, after)) as frames:
                        async for frame in frames:
                            if frame["type"] == "status" and isinstance(frame["data"].get("event_id"), str):
                                after = frame["data"]["event_id"]
                            yield frame
                    return
                except (_ConnectionLost, TimeoutError) as error:
                    if connection is not None:
                        await self._close(connection)
                    if attempt == self._max_retries or not self._active:
                        raise SpooltailFeedbackError(
                            503, "Spooltail progress connection was lost", task_id=task_id
                        ) from error
                    await asyncio.sleep(_backoff(attempt))
                except SpooltailFeedbackError as error:
                    if connection is not None or error.status not in _RETRYABLE_STATUS or attempt == self._max_retries:
                        raise
                    await asyncio.sleep(_backoff(attempt))
        finally:
            self._watching.remove(task_id)

    async def _watch_connection(
        self, connection: _Connection, task_id: str, after: str | None
    ) -> AsyncGenerator[dict[str, Any]]:
        topic = self._topics["status_topic"]
        watch = _Watch()
        connection.watches[task_id] = watch
        terminal = False
        try:
            await self._send(
                connection, _encode({"op": "subscribe", "topic": topic, "task_id": task_id, "after": after})
            )
            async with asyncio.timeout(self._timeout):
                await watch.available.wait()
            while True:
                while not watch.frames:
                    if watch.overflow:
                        raise SpooltailFeedbackError(429, "Spooltail progress buffer is full", task_id=task_id)
                    if connection.failure is not None:
                        raise connection.failure
                    await watch.available.wait()
                    watch.available.clear()
                frame = watch.frames.popleft()
                terminal = frame["type"] in {"gap", "error"} or (
                    frame["type"] == "status" and str(frame["data"].get("status")).lower() in _TERMINAL_STATUS
                )
                yield frame
                if terminal:
                    return
        finally:
            connection.watches.pop(task_id)
            if not terminal and connection.failure is None:
                if not watch.ready:
                    await self._close(connection)
                else:
                    with suppress(_ConnectionLost, TimeoutError):
                        await self._send(connection, _encode({"op": "unsubscribe", "topic": topic, "task_id": task_id}))

    async def _get_connection(self) -> _Connection:
        from websockets.exceptions import InvalidHandshake, InvalidStatus

        async with self._connect_lock:
            if not self._active:
                raise _ConnectionLost("Spooltail feedback session is closed")
            if self._connection is not None and self._connection.failure is None:
                return self._connection
            try:
                socket = await _connect_without_redirects(
                    self._url,
                    additional_headers=self._headers,
                    open_timeout=self._timeout,
                    close_timeout=self._timeout,
                    max_size=2 * 1024 * 1024,
                )
            except InvalidStatus as error:
                raise SpooltailFeedbackError(
                    error.response.status_code, "Spooltail WebSocket upgrade was rejected"
                ) from error
            except (OSError, TimeoutError, InvalidHandshake) as error:
                raise _ConnectionLost(str(error)) from error
            connection = _Connection(socket)
            connection.reader = asyncio.create_task(self._read(connection))
            self._connection = connection
            return connection

    async def _send(self, connection: _Connection, command: str) -> None:
        from websockets.exceptions import ConnectionClosed

        if connection.failure is not None:
            raise connection.failure
        try:
            async with asyncio.timeout(self._timeout):
                await connection.socket.send(command)
        except (ConnectionClosed, OSError, TimeoutError) as error:
            connection.fail(_ConnectionLost("Spooltail WebSocket closed while sending a command"))
            raise _ConnectionLost("Spooltail WebSocket could not send a command") from error

    async def _read(self, connection: _Connection) -> None:
        from websockets.exceptions import ConnectionClosed

        try:
            async for raw in connection.socket:
                try:
                    frame = json.loads(raw)
                except (ValueError, UnicodeError) as error:
                    raise _ProtocolError("Spooltail returned a malformed WebSocket frame") from error
                if not isinstance(frame, dict) or not isinstance(frame.get("type"), str):
                    raise _ProtocolError("Spooltail returned an invalid WebSocket frame")
                self._dispatch(connection, frame)
        except (ConnectionClosed, OSError):
            pass
        except SpooltailFeedbackError as error:
            connection.fail(error)
        finally:
            connection.fail(_ConnectionLost("Spooltail WebSocket closed"))
            await connection.socket.close()

    def _dispatch(self, connection: _Connection, frame: dict[str, Any]) -> None:
        kind = frame["type"]
        topic, task_id, feedback_id = (frame.get(key) for key in ("topic", "task_id", "feedback_id"))
        if kind in {"control_accepted", "error"} and isinstance(feedback_id, str):
            if isinstance(topic, str) and isinstance(task_id, str):
                pending = connection.pending.get((topic, task_id, feedback_id))
                if pending is not None and not pending.done():
                    pending.set_result(frame)
        elif topic == self._topics["status_topic"] and isinstance(task_id, str):
            watch = connection.watches.get(task_id)
            if watch is not None and kind in {"ready", "status", "gap", "error"}:
                if not isinstance(frame.get("data"), dict):
                    raise _ProtocolError("Spooltail returned invalid status data")
                watch.receive(frame, self._status_buffer)
        elif kind == "error" and topic is None:
            message = str(frame.get("error", "Spooltail rejected a WebSocket command"))
            status = frame.get("status")
            if type(status) is int and 400 <= status < 600:
                raise SpooltailFeedbackError(status, message)
            raise _ProtocolError(message)

    async def _close(self, connection: _Connection) -> None:
        connection.fail(_ConnectionLost("Spooltail WebSocket closed"))
        await connection.socket.close()
        if connection.reader is not None:
            await asyncio.shield(connection.reader)

    def _require_open(self) -> None:
        if not self._active:
            raise RuntimeError("Use the Spooltail feedback session as an async context manager")


def _connect_without_redirects(url: str, **options: Any) -> connect:
    from websockets.asyncio.client import connect

    class DirectConnection(connect):
        def process_redirect(self, exc: Exception) -> Exception:
            # Keep caller headers and broker commands scoped to the configured endpoint.
            return exc

    return DirectConnection(url, **options)


def _validate_identifier(value: str) -> None:
    if (
        not isinstance(value, str)
        or not 1 <= len(value.encode("utf-8")) <= 256
        or any(category(c) == "Cc" for c in value)
    ):
        raise ValueError("Spooltail identifiers must be 1..256 UTF-8 bytes without control characters")


def _encode(command: dict[str, Any]) -> str:
    encoded = json.dumps(command, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > _MAX_COMMAND_BYTES:
        raise ValueError("Spooltail WebSocket commands must fit within 8192 UTF-8 bytes")
    return encoded


def _receipt(frame: dict[str, Any], task_id: str, feedback_id: str) -> SpooltailFeedbackReceipt:
    data = frame.get("data")
    if not isinstance(data, dict):
        raise _ProtocolError("Spooltail returned an invalid feedback receipt")
    offset, partition = data.get("offset"), data.get("partition")
    if (
        type(offset) is not int
        or offset < 0
        or (partition is not None and (type(partition) is not int or partition < 0))
    ):
        raise _ProtocolError("Spooltail returned an invalid feedback position")
    return SpooltailFeedbackReceipt(task_id, feedback_id, offset, partition)


def _backoff(attempt: int) -> float:
    return 0.05 * (2 ** min(attempt, 4))
