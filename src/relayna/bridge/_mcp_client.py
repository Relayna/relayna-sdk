"""Optional MCP dependencies stay behind the worker's context manager."""

from __future__ import annotations

from collections.abc import AsyncIterator
from dataclasses import dataclass
from typing import Any

import httpx2
import mcp
from mcp.client.streamable_http import streamable_http_client
from mcp.types import TextContent

from ..contracts.interactions import _ObjectSchema
from ._base import BridgeFailure

_MAX_MESSAGE = 1_048_576


class _BoundedBody(httpx2.AsyncByteStream):
    """Cap JSON replies, which the MCP transport otherwise buffers in full."""

    def __init__(self, stream: httpx2.AsyncByteStream):
        self.stream = stream

    async def __aiter__(self) -> AsyncIterator[bytes]:
        remaining = _MAX_MESSAGE
        async for chunk in self.stream:
            remaining -= len(chunk)
            if remaining < 0:
                raise BridgeFailure("response_too_large")
            yield chunk

    async def aclose(self) -> None:
        await self.stream.aclose()


async def _bound_cleanup(request: httpx2.Request) -> None:
    # ReadBridge owns the attempt deadline. A simultaneous POST read timeout
    # can cancel the MCP transport while it is sending the session DELETE.
    # Cleanup can run after that deadline, so give it its own socket timeouts.
    if request.method == "DELETE":
        request.extensions["timeout"] = httpx2.Timeout(5).as_dict()


async def _check_response(response: httpx2.Response) -> None:
    # MCP can follow same-origin redirects even with HTTP client redirects disabled.
    if response.is_redirect or response.headers.get("content-encoding", "identity").lower() != "identity":
        raise BridgeFailure("upstream_rejected")
    if response.status_code in (408, 429, 500, 502, 503, 504):
        raise BridgeFailure("upstream_unavailable", retryable=True)
    if not response.headers.get("content-type", "").lower().startswith("text/event-stream"):
        assert isinstance(response.stream, httpx2.AsyncByteStream)
        response.stream = _BoundedBody(response.stream)


def _fields(schema: _ObjectSchema) -> dict[str, Any]:
    return {key: prop.model_dump(exclude={"title", "description"}) for key, prop in schema.properties.items()}


def _check_tool(tool: mcp.Tool, expected: _ObjectSchema) -> None:
    hints = tool.annotations
    if hints and (hints.read_only_hint is False or hints.destructive_hint is True):
        raise BridgeFailure("unsafe_tool")
    try:
        schema = _ObjectSchema.model_validate(tool.input_schema)
    except ValueError:
        raise BridgeFailure("schema_mismatch") from None
    if set(schema.required) != set(expected.required) or _fields(schema) != _fields(expected):
        raise BridgeFailure("schema_mismatch")
    if tool.output_schema is not None:
        raise BridgeFailure("unsupported_result")


async def _find_tool(client: mcp.Client, name: str) -> mcp.Tool:
    cursor = None
    seen = set()
    match = None
    for _ in range(16):
        page = await client.list_tools(cursor=cursor)
        for tool in page.tools:
            if tool.name == name:
                if match is not None:
                    raise BridgeFailure("ambiguous_tool")
                match = tool
        cursor = page.next_cursor
        if cursor is None:
            if match is None:
                raise BridgeFailure("tool_not_found")
            return match
        if cursor in seen:
            break
        seen.add(cursor)
    raise BridgeFailure("discovery_limit")


def _failure(exc: Exception) -> BridgeFailure:
    # A transport task and its session can wrap the same failure in nested groups.
    while isinstance(exc, ExceptionGroup) and len(exc.exceptions) == 1:
        exc = exc.exceptions[0]
    if isinstance(exc, BridgeFailure):
        return exc
    if isinstance(exc, mcp.RequestTimeoutError | httpx2.TimeoutException | TimeoutError):
        return BridgeFailure("timeout", retryable=True)
    if isinstance(exc, mcp.SessionNotFoundError | mcp.ConnectionClosedError | httpx2.TransportError):
        return BridgeFailure("upstream_unavailable", retryable=True)
    return BridgeFailure("protocol_error")


@dataclass(frozen=True, repr=False)
class ToolClient:
    server: str
    name: str
    headers: dict[str, str]
    limit: int

    async def call(self, schema: _ObjectSchema, arguments: dict[str, Any]) -> str:
        # No remote session, cookies or discovered schemas survive a delivery.
        try:
            async with httpx2.AsyncClient(
                headers={**self.headers, "Accept-Encoding": "identity"},
                timeout=httpx2.Timeout(None, connect=10),
                trust_env=False,
                event_hooks={"request": [_bound_cleanup], "response": [_check_response]},
            ) as http:
                transport = streamable_http_client(self.server, http_client=http, max_sse_event_size=_MAX_MESSAGE)
                async with mcp.Client(transport, cache=None, validate_tool_results=False) as client:
                    _check_tool(await _find_tool(client, self.name), schema)
                    # A high-level Client.call_tool may relist and resend after a header
                    # mismatch. Only invoke the version we have just checked.
                    result = await client.session.call_tool(self.name, arguments)
        except Exception as exc:
            raise _failure(exc) from None

        if result.is_error:
            raise BridgeFailure("tool_error")
        if result.structured_content is not None or len(result.content) != 1:
            raise BridgeFailure("unsupported_result")
        item = result.content[0]
        if not isinstance(item, TextContent) or not item.text:
            raise BridgeFailure("unsupported_result")
        if len(item.text.encode("utf-8")) > self.limit:
            raise BridgeFailure("response_too_large")
        return item.text
