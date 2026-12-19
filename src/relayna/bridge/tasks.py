"""Optional MCP Tasks 2026-07-28 server for one read-only portable service."""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from functools import wraps
from typing import Any
from uuid import uuid4

from mcp import types
from mcp.server import Extension, MethodBinding, Server, ServerRequestContext, apply_extensions
from mcp.shared.exceptions import MCPError
from pydantic import Field

from .._portable_types import SealedError
from ..service import RelaynaService
from ._checkpoints import CheckpointStore, checkpoint_prefix, digest

_VERSION = "2026-07-28"
_TASKS = "io.modelcontextprotocol/tasks"
type _Context = ServerRequestContext[Any, Any]


def _guard[**P, T](handler: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
    """Keep transport, identity provider and storage exceptions out of JSON-RPC responses."""

    @wraps(handler)
    async def wrapped(*args: P.args, **kwargs: P.kwargs) -> T:
        try:
            return await handler(*args, **kwargs)
        except MCPError:
            raise
        except Exception:
            raise MCPError(-32603, "Task service unavailable") from None

    return wrapped


class _TaskParams(types.RequestParams):
    task_id: str = Field(alias="taskId", pattern=r"^[a-f0-9]{32}$")


def _require_tasks(ctx: _Context) -> None:
    capabilities = ctx.session.client_capabilities
    if ctx.protocol_version != _VERSION or not capabilities or _TASKS not in (capabilities.extensions or {}):
        raise MCPError(
            -32021, "Missing required client capability", {"requiredCapabilities": {"extensions": {_TASKS: {}}}}
        )


def task_server(
    service: RelaynaService,
    *,
    deployment: str,
    owners: CheckpointStore,
    principal: Callable[[_Context], Awaitable[str | None]],
    ttl_ms: int = 3600000,
) -> Server[Any]:
    """Map one read-only service to a tool. Resolve a trusted tenant/user ID on every request."""
    if (
        service.profile.mode != "standard"
        or service.profile.side_effects != "read_only"
        or service.profile.output != "text"
        or not service.profile.cancellation
    ):
        raise ValueError("Tasks requires a standard, cancellable read-only text service")
    if type(ttl_ms) is not int or ttl_ms <= 0 or not callable(principal):
        raise ValueError("Set a positive task lifetime and an identity resolver")
    prefix = "mcp:" + checkpoint_prefix(owners, deployment, service.name, _VERSION)

    async def identity(ctx: _Context) -> str:
        user = await principal(ctx)
        if not isinstance(user, str) or not user.strip():
            raise MCPError(-32602, "Access denied")
        return digest(user)

    @_guard
    async def listing(ctx: _Context, params: types.PaginatedRequestParams | None) -> types.ListToolsResult:
        await identity(ctx)
        schema = service.descriptor.input_schema.model_dump() | {"additionalProperties": False}
        return types.ListToolsResult(
            tools=[types.Tool(name=service.name, description=service.profile.title, input_schema=schema)]
        )

    async def lookup(task_id: str, user: str) -> dict[str, Any]:
        unknown = MCPError(-32602, "Unknown task")
        if await owners.read(prefix + task_id) != user:
            raise unknown
        task = await service._client().latest(f"{service.name}.tasks", task_id)
        if task is None:
            raise unknown
        created = task.event["created_at"]
        if (datetime.now(UTC) - datetime.fromisoformat(created)).total_seconds() * 1000 >= ttl_ms:
            raise unknown
        record = await service.latest(task_id)
        event = record.event if record else {}
        result: dict[str, Any] = {
            "taskId": task_id,
            "status": "working",
            "createdAt": created,
            "lastUpdatedAt": event.get("timestamp", created),
            "ttlMs": ttl_ms,
            "pollIntervalMs": 1000,
        }
        if event.get("status") == "cancelled":
            result["status"] = "cancelled"
        elif event.get("status") in ("completed", "failed"):
            # Business failures are tool errors. The extension reserves 'failed' for JSON-RPC errors.
            failed = event["status"] == "failed"
            text = "Operation failed" if failed else event["result"]["text"]
            result.update(
                status="completed",
                result={"resultType": "complete", "isError": failed, "content": [{"type": "text", "text": text}]},
            )
        return result

    @_guard
    async def call(ctx: _Context, params: types.CallToolRequestParams) -> dict[str, Any]:
        user = await identity(ctx)
        _require_tasks(ctx)
        task_id = uuid4().hex
        args = params.arguments or {}
        try:
            if params.name != service.name:
                raise ValueError
            service.descriptor.input_schema.validate_input(args)
        except ValueError:
            raise MCPError(-32602, "Unknown tool or invalid input") from None
        if not await owners.compare_and_set(prefix + task_id, None, user):
            raise MCPError(-32603, "Cannot reserve task")
        await service.submit(task_id, args)
        return {"resultType": "task", **await lookup(task_id, user)}

    @_guard
    async def control(ctx: _Context, params: _TaskParams) -> dict[str, Any]:
        user = await identity(ctx)
        _require_tasks(ctx)
        task = await lookup(params.task_id, user)
        if ctx.method == "tasks/get":
            return {"resultType": "complete", **task}
        if task["status"] == "working":
            try:
                await service._cancel(params.task_id)
            except SealedError:
                # Cancellation is cooperative. A concurrent completion wins.
                pass
        return {"resultType": "complete"}

    class Tasks(Extension):
        identifier = _TASKS

        def methods(self) -> list[MethodBinding]:
            return [
                MethodBinding(name, _TaskParams, control, protocol_versions=frozenset({_VERSION}))
                for name in ("tasks/get", "tasks/cancel")
            ]

    server: Server[Any] = Server(service.name, on_list_tools=listing)
    server.add_request_handler("tools/call", types.CallToolRequestParams, call)
    apply_extensions(server, [Tasks()])
    return server
