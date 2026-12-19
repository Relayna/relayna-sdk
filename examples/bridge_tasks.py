"""Expose the slow HTTP report as an MCP Tasks tool and poll it from an agent."""

import asyncio
import os
from itertools import count
from secrets import compare_digest, token_urlsafe
from typing import Any

import httpx
from redis.asyncio import Redis

from relayna.bridge import HTTPBridge, RedisCheckpointStore
from relayna.bridge.tasks import task_server

VERSION = "2026-07-28"
TASKS = "io.modelcontextprotocol/tasks"


async def agent(client: httpx.AsyncClient):
    request_ids = count(1)

    async def rpc(method: str, **params: Any):
        # The stateless protocol needs these capabilities on every request.
        meta = {
            "io.modelcontextprotocol/protocolVersion": VERSION,
            "io.modelcontextprotocol/clientInfo": {"name": "report-reader", "version": "1"},
            "io.modelcontextprotocol/clientCapabilities": {"extensions": {TASKS: {}}},
        }
        headers = {
            "MCP-Protocol-Version": VERSION,
            "MCP-Method": method,
            "Accept": "application/json, text/event-stream",
        }
        if method == "tools/call":
            headers["MCP-Name"] = params["name"]
        response = await client.post(
            "/mcp",
            headers=headers,
            json={"jsonrpc": "2.0", "id": next(request_ids), "method": method, "params": {"_meta": meta, **params}},
        )
        response.raise_for_status()
        message = response.json()
        if "error" in message:
            raise RuntimeError(message["error"]["code"])
        return message["result"]

    discovery = await rpc("server/discover")
    if TASKS not in discovery["capabilities"]["extensions"]:
        raise RuntimeError("Server does not offer MCP Tasks")
    tools = await rpc("tools/list")
    state = await rpc("tools/call", name=tools["tools"][0]["name"], arguments={"month": "2026-11"})
    task_id = state["taskId"]
    print("Created MCP task", task_id)
    while state["status"] == "working":
        await asyncio.sleep(state["pollIntervalMs"] / 1000)
        state = await rpc("tasks/get", taskId=task_id)
    if state["status"] != "completed" or state["result"]["isError"]:
        raise RuntimeError("Report did not complete successfully")
    print("Completed:", state["result"]["content"][0]["text"])


async def main():
    authorization = f"Bearer {token_urlsafe()}"

    async def principal(ctx):
        supplied = ctx.request.headers.get("authorization", "").encode()
        return "demo:reader" if compare_digest(supplied, authorization.encode()) else None

    bridge = HTTPBridge(
        name=os.getenv("BRIDGE_NAME", "report-tool"),
        descriptor={
            "version": "1.0",
            "title": "Monthly report",
            "input_schema": {
                "type": "object",
                "properties": {"month": {"type": "string", "maxLength": 7}},
                "required": ["month"],
            },
            "actions": [],
        },
        method="POST",
        url=os.getenv("REPORT_URL", "http://127.0.0.1:8091/monthly"),
        side_effects="read_only",
        result_field="summary",
        cancellation=True,
    )
    service = bridge.service
    async with Redis.from_url(os.environ["BRIDGE_REDIS_URL"], socket_timeout=5) as db, service, bridge:
        server = task_server(service, deployment="demo", owners=RedisCheckpointStore(db), principal=principal)
        app = server.streamable_http_app(json_response=True)
        # Exercise /mcp in-process. The worker calls the real loopback HTTP server.
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://127.0.0.1:8095",
                headers={"Authorization": authorization},
            ) as client,
            asyncio.timeout(30),
            asyncio.TaskGroup() as workers,
        ):
            workers.create_task(service.run_forever(bridge.handle))
            try:
                await agent(client)
            finally:
                service.stop()


if __name__ == "__main__":
    asyncio.run(main())
