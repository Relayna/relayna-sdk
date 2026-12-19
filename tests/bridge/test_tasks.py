"""Wire requests against the pinned MCP Tasks extension with per-request capabilities."""

import asyncio
from unittest.mock import AsyncMock

import httpx
import pytest
from redis.asyncio import Redis

from relayna import RelaynaService
from relayna.bridge import RedisCheckpointStore
from relayna.bridge.tasks import task_server

VERSION = "2026-07-28"
TASKS = "io.modelcontextprotocol/tasks"
SPEC = {
    "version": "1.0",
    "title": "Read",
    "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]},
    "actions": [],
}


async def rpc(client, method, params=None, *, user="first", extension=True):
    meta = {
        "io.modelcontextprotocol/protocolVersion": VERSION,
        "io.modelcontextprotocol/clientInfo": {"name": "tester", "version": "1"},
        "io.modelcontextprotocol/clientCapabilities": {"extensions": {TASKS: {}}} if extension else {},
    }
    headers = {
        "MCP-Protocol-Version": VERSION,
        "MCP-Method": method,
        "Accept": "application/json, text/event-stream",
        "Authorization": user,
    }
    if method == "tools/call":
        headers["MCP-Name"] = params["name"]
    response = await client.post(
        "/mcp",
        headers=headers,
        json={"jsonrpc": "2.0", "id": 1, "method": method, "params": {"_meta": meta, **(params or {})}},
    )
    assert response.status_code == (400 if response.json().get("error", {}).get("code") == -32021 else 200), (
        response.text
    )
    return response.json()


async def principal(ctx):
    return ctx.request.headers["authorization"] or None


@pytest.mark.asyncio
async def test_task_wire(live, checkpoint_url, serve_mcp):
    service = RelaynaService(name=live, descriptor=SPEC, cancellation=True, side_effects="read_only")
    async with asyncio.timeout(15), Redis.from_url(checkpoint_url) as redis, service:
        server = task_server(service, deployment="demo", owners=RedisCheckpointStore(redis), principal=principal)
        app = server.streamable_http_app(json_response=True)
        async with serve_mcp(app) as url, httpx.AsyncClient(base_url=url.removesuffix("/mcp")) as client:
            discovery = await rpc(client, "server/discover")
            assert TASKS in discovery["result"]["capabilities"]["extensions"], discovery
            listing = await rpc(client, "tools/list")
            assert listing["result"]["tools"][0]["name"] == live, listing
            params = {"name": live, "arguments": {"q": "one"}}
            for invalid in (params | {"name": "different"}, params | {"arguments": {"q": False}}):
                assert (await rpc(client, "tools/call", invalid))["error"]["code"] == -32602
            assert (await rpc(client, "tools/list", user=""))["error"]["code"] == -32602
            unsupported = await rpc(client, "tools/call", params, extension=False)
            assert unsupported["error"]["code"] == -32021, unsupported
            assert not await service.run_once(AsyncMock())
            created = await rpc(client, "tools/call", params)
            assert created["result"]["resultType"] == "task", created
            ref = {"taskId": created["result"]["taskId"]}
            assert (await rpc(client, "tasks/get", ref, extension=False))["error"]["code"] == -32021
            state = await rpc(client, "tasks/get", ref)
            assert state["result"]["status"] == "working", state
            assert (await rpc(client, "tasks/get", ref, user="other"))["error"]["code"] == -32602
            assert (await rpc(client, "tasks/cancel", ref, user="other"))["error"]["code"] == -32602

            async def work(task, ctx):
                await ctx.publish_status(status="completed", result={"text": task.payload["q"]})

            while not await service.run_once(work):
                await asyncio.sleep(0.01)
            done = (await rpc(client, "tasks/get", ref))["result"]
            assert done["status"] == "completed" and done["result"]["content"] == [{"type": "text", "text": "one"}]
            created = await rpc(client, "tools/call", params)
            ref = {"taskId": created["result"]["taskId"]}
            assert (await rpc(client, "tasks/cancel", ref))["result"]["resultType"] == "complete"
            while not await service.run_once(work):
                await asyncio.sleep(0.01)
            assert (await rpc(client, "tasks/get", ref))["result"]["status"] == "cancelled"


def test_server_settings():
    from relayna.bridge import CheckpointStore

    owners = AsyncMock(spec=CheckpointStore)
    for effects, cancel in [("external", True), ("read_only", False)]:
        service = RelaynaService(
            name="lookup", backend="spooltail", descriptor=SPEC, cancellation=cancel, side_effects=effects
        )
        with pytest.raises(ValueError):
            task_server(service, deployment="test", owners=owners, principal=principal)
    service = RelaynaService(
        name="lookup", backend="spooltail", descriptor=SPEC, cancellation=True, side_effects="read_only"
    )
    with pytest.raises(ValueError):
        task_server(service, deployment="test", owners=owners, principal=principal, ttl_ms=0)


@pytest.mark.asyncio
async def test_task_boundaries(serve_mcp):
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from relayna._portable_types import SealedError
    from relayna.bridge import CheckpointStore
    from relayna.bridge._checkpoints import digest

    owners = AsyncMock(spec=CheckpointStore)
    service = RelaynaService(
        name="lookup", backend="spooltail", descriptor=SPEC, cancellation=True, side_effects="read_only"
    )
    transport = AsyncMock()
    service._client = lambda: transport
    service.latest = AsyncMock(return_value=None)
    server = task_server(service, deployment="test", owners=owners, principal=principal)
    app = server.streamable_http_app(json_response=True)
    async with serve_mcp(app) as url, httpx.AsyncClient(base_url=url.removesuffix("/mcp")) as client:
        ref = {"taskId": "a" * 32}
        owners.compare_and_set.return_value = False
        assert (await rpc(client, "tools/call", {"name": "lookup", "arguments": {"q": "x"}}))["error"]["code"] == -32603
        owners.read.return_value = digest("first")
        for record in (None, SimpleNamespace(event={"created_at": "2020-01-01T00:00:00Z"})):
            transport.latest.return_value = record
            assert (await rpc(client, "tasks/get", ref))["error"]["code"] == -32602
        transport.latest.return_value = SimpleNamespace(event={"created_at": datetime.now(UTC).isoformat()})
        transport.publish.side_effect = SealedError
        assert (await rpc(client, "tasks/cancel", ref))["result"]["resultType"] == "complete"
        service.latest.return_value = SimpleNamespace(event={"status": "failed", "message": "private"})
        done = (await rpc(client, "tasks/get", ref))["result"]
        assert done["status"] == "completed" and done["result"]["isError"] and "private" not in str(done)
        owners.read.side_effect = ConnectionError("private details")
        result = await rpc(client, "tasks/get", ref)
        assert result["error"]["code"] == -32603 and "private" not in str(result)
