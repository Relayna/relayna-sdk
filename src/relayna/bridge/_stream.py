"""Bounded read-only SSE feeds with explicit completion and optional cursor recovery."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncGenerator
from contextlib import aclosing
from typing import Any, Literal

import httpx
from pydantic import Field

from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor, TaskEnvelope
from ..service import ServiceContext
from ._base import BridgeFailure, task_arguments
from ._checkpoints import Checkpoint, CheckpointStore, Record, checkpoint_prefix, digest
from ._http import HTTPBridge
from ._remote import HeaderProvider


class _Stream(Record):
    sequence: int = Field(default=0, ge=0)
    last_size: int = Field(default=0, ge=0)
    text: str = ""
    complete: bool = False


async def _events(response: httpx.Response, limit: int) -> AsyncGenerator[tuple[str, str, str]]:
    """Cap raw bytes before line decoding, including comments and incomplete frames."""
    if response.status_code != 200:
        raise BridgeFailure("upstream_rejected")
    if (
        response.headers.get("content-type", "").split(";")[0].strip().lower() != "text/event-stream"
        or response.headers.get("content-encoding", "identity").lower() != "identity"
    ):
        raise BridgeFailure("invalid_response")
    buffer = bytearray()
    kind = cursor = ""
    data: list[str] = []
    async for chunk in response.aiter_raw():
        limit -= len(chunk)
        if limit < 0:
            raise BridgeFailure("response_too_large")
        buffer.extend(chunk)
        lines = buffer.split(b"\n")
        buffer = lines.pop()
        for raw in lines:
            line = raw.removesuffix(b"\r").decode()
            if not line:
                if data:
                    yield kind, cursor, "\n".join(data)
                data = []
                kind = cursor = ""
            else:
                name, _, value = line.partition(":")
                value = value.removeprefix(" ")
                if name == "data":
                    data.append(value)
                elif name == "id":
                    cursor = value
                elif name == "event":
                    kind = value
    # EOF can interrupt a UTF-8 codepoint or an entire event. Discard the tail.


class SSEBridge(HTTPBridge):
    """Read a GET feed of delta events. Only a done event commits the assembled text."""

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        side_effects: Literal["read_only"],
        url: str,
        deployment: str,
        operation_version: str,
        checkpoints: CheckpointStore,
        resume: bool = False,
        max_events: int = 128,
        max_response_bytes: int = 65_536,
        headers: HeaderProvider | None = None,
        timeout_seconds: float = 60,
        backend: str | None = None,
        cancellation: bool = False,
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        super().__init__(
            name=name,
            descriptor=descriptor,
            side_effects=side_effects,
            method="GET",
            url=url,
            headers=headers,
            max_response_bytes=max_response_bytes,
            timeout_seconds=timeout_seconds,
            backend=backend,
            cancellation=cancellation,
            retry_policy=retry_policy,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )
        if type(resume) is not bool or type(max_events) is not int or not 1 <= max_events <= 1024:
            raise ValueError("Set a boolean resume flag and 1..1024 delta events")
        if not 0.001 <= timeout_seconds <= 31_536_000:
            raise ValueError("Stream timeout must be between one millisecond and 365 days")
        self._prefix = checkpoint_prefix(checkpoints, deployment, name, operation_version)
        self._store = checkpoints
        self._version = operation_version
        self._resume = resume
        self._events = max_events

    async def handle(self, task: TaskEnvelope, context: ServiceContext) -> None:
        if self._transport is None:
            raise RuntimeError("Open SSEBridge before running the worker")
        cp = Checkpoint(self._store, self._prefix + task.task_id)
        try:
            args = task_arguments(self.service, task)
            fingerprint = digest([task.payload, str(self._url), self._resume])
            key = digest(["stream", cp.key, self._version])
        except ValueError:
            await context.publish_status(status="failed", meta={"bridge": {"code": "invalid_input"}})
            return
        try:
            record = await cp.load(_Stream)
            if record is None:
                if context.redelivered:
                    raise BridgeFailure("checkpoint_missing")
                record = await cp.save(
                    _Stream(
                        version="1",
                        revision=1,
                        operation_version=self._version,
                        fingerprint=fingerprint,
                        request_key=key,
                        deadline_ms=int(time.time() * 1000 + self._timeout * 1000),
                    )
                )
            elif (
                record.fingerprint != fingerprint
                or record.operation_version != self._version
                or record.request_key != key
                or record.sequence > self._events
                or len(record.text.encode()) > self._limit
                or bool(record.text) != bool(record.sequence)
                or bool(record.text) != bool(record.last_size)
                or record.last_size > len(record.text)
                or (record.complete and not record.text)
            ):
                raise BridgeFailure("checkpoint_mismatch")
            if not record.complete:
                if record.sequence and not self._resume:
                    raise BridgeFailure("stream_interrupted")
                remaining = record.deadline_ms / 1000 - time.time()
                if remaining <= 0:
                    raise BridgeFailure("timeout")
                async with asyncio.timeout(remaining):
                    if record.sequence:
                        # Repair an interrupted publish before advancing the upstream cursor.
                        latest = await self.service.latest(task.task_id)
                        if (
                            not latest
                            or latest.event.get("meta", {}).get("bridge", {}).get("sequence") != record.sequence
                        ):
                            await self._progress(record, context)
                    record = await self._consume(cp, record, args, context)
        except TimeoutError:
            code = "timeout"
        except BridgeFailure as exc:
            if exc.retryable and context.retry_attempt < context.max_retries:
                raise
            code = exc.code
        else:
            await context.publish_status(status="completed", result={"text": record.text})
            return
        await context.publish_status(status="failed", meta={"bridge": {"code": code}})

    async def _consume(self, cp: Checkpoint, record: _Stream, args: dict[str, Any], context: ServiceContext) -> _Stream:
        assert self._transport is not None
        headers = self._headers.copy()
        headers.update({"accept": "text/event-stream", "accept-encoding": "identity"})
        if record.sequence:
            headers["Last-Event-ID"] = str(record.sequence)
        try:
            request = httpx.Request("GET", self._url, headers=headers, params=args)
            async with aclosing(await self._transport.handle_async_request(request)) as response:
                async with aclosing(_events(response, self._limit)) as events:
                    async for kind, cursor, text in events:
                        if kind == "done" and not text and record.text:
                            return await cp.save(record, complete=True)
                        if kind != "delta" or not text:
                            raise BridgeFailure("invalid_response")
                        index = record.sequence + 1
                        if self._resume and cursor != str(index):
                            raise BridgeFailure("stream_gap")
                        if index > self._events:
                            raise BridgeFailure("event_limit")
                        combined = record.text + text
                        if len(combined.encode()) > self._limit:
                            raise BridgeFailure("response_too_large")
                        record = await cp.save(record, text=combined, sequence=index, last_size=len(text))
                        await self._progress(record, context)
        except (httpx.InvalidURL, UnicodeError):
            raise BridgeFailure("invalid_response") from None
        except httpx.TransportError:
            # The retry rule is the same for a broken connection and an early EOF.
            pass
        raise BridgeFailure("stream_interrupted", retryable=self._resume and record.sequence > 0)

    @staticmethod
    async def _progress(record: _Stream, context: ServiceContext) -> None:
        await context.publish_status(
            status="running",
            meta={
                "bridge": {"phase": "streaming", "sequence": record.sequence, "delta": record.text[-record.last_size :]}
            },
        )
