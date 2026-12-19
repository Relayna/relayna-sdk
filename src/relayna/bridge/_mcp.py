"""Expose one explicitly selected read-only MCP tool."""

from __future__ import annotations

import re
from types import TracebackType
from typing import TYPE_CHECKING, Any, Literal, Self

from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor
from ._base import BridgeFailure, ReadBridge
from ._remote import HeaderProvider, endpoint, load_headers

if TYPE_CHECKING:
    from ._mcp_client import ToolClient


class MCPBridge(ReadBridge):
    """Call a fixed Streamable HTTP tool. Only workers need relayna[bridge-mcp]."""

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        side_effects: Literal["read_only"],
        server: str,
        tool: str,
        headers: HeaderProvider | None = None,
        timeout_seconds: float = 60,
        max_result_bytes: int = 65_536,
        backend: str | None = None,
        cancellation: bool = False,
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        self._server = str(endpoint(server))
        if not re.fullmatch(r"[a-zA-Z0-9_.-]{1,128}", tool):
            raise ValueError("Invalid MCP tool name")
        if type(max_result_bytes) is not int or not 1 <= max_result_bytes <= 131_072:
            raise ValueError("max_result_bytes must be between 1 and 131072")
        if headers is not None and not callable(headers):
            raise ValueError("Supply a worker header provider")
        super().__init__(
            name=name,
            descriptor=descriptor,
            side_effects=side_effects,
            backend=backend,
            cancellation=cancellation,
            retry_policy=retry_policy,
            timeout_seconds=timeout_seconds,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )
        self._tool = tool
        self._provider = headers
        self._limit = max_result_bytes
        self._client: ToolClient | None = None

    async def __aenter__(self) -> Self:
        if self._client is not None:
            raise RuntimeError("Bridge already open")
        try:
            from ._mcp_client import ToolClient
        except ModuleNotFoundError as exc:
            raise ImportError("Install relayna[bridge-mcp] in the worker to use MCPBridge") from exc
        self._client = ToolClient(
            self._server, self._tool, dict(load_headers(self._provider)), self._timeout, self._limit
        )
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._client = None

    async def _call(self, arguments: dict[str, Any]) -> str:
        if self._client is None:
            raise BridgeFailure("worker_unavailable")
        return await self._client.call(self.service.descriptor.input_schema, arguments)
