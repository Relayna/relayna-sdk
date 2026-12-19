"""Call the report MCP tool through Relayna. See docs/bridge.md for setup."""

import asyncio
import os
from uuid import uuid4

from relayna.bridge import MCPBridge


def create_server():
    """A standalone Streamable HTTP server with an ordinary text tool."""
    from mcp.server import MCPServer

    server = MCPServer("reports")

    @server.tool(structured_output=False)
    async def monthly(month: str) -> str:
        await asyncio.sleep(2)
        return f"Report for {month}"

    return server.streamable_http_app()


def report_bridge() -> MCPBridge:
    return MCPBridge(
        name=os.getenv("BRIDGE_NAME", "monthly-mcp-report"),
        descriptor={
            "version": "1.0",
            "title": "Monthly report",
            "input_schema": {
                "type": "object",
                "properties": {"month": {"type": "string"}},
                "required": ["month"],
            },
            "actions": [],
        },
        server=os.getenv("REPORT_MCP_SERVER", "http://127.0.0.1:8092/mcp"),
        tool="monthly",
        side_effects="read_only",
    )


async def main() -> None:
    bridge = report_bridge()
    service = bridge.service
    async with asyncio.timeout(90), service, bridge:
        task_id = await service.submit(uuid4().hex, {"month": "2026-11"})
        print("Submitted", task_id)
        while not await service.run_once(bridge.handle):
            await asyncio.sleep(0.05)
        record = await service.latest(task_id)
        if record is None or record.event["status"] != "completed":
            raise RuntimeError(f"Check status for task {task_id}")
        print(record.event["result"]["text"])


if __name__ == "__main__":
    asyncio.run(main())
