"""A blocking report endpoint with no knowledge of Relayna or streaming."""

import asyncio
import json
import os
from dataclasses import dataclass, field

import pytest
import pytest_asyncio


@dataclass
class ReportServer:
    url: str = ""
    requests: list[dict] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    parallel: asyncio.Event = field(default_factory=asyncio.Event)
    active: int = 0
    peak: int = 0

    async def wait_for_release(self, payload):
        self.requests.append(payload)
        self.started.set()
        self.active += 1
        self.peak = max(self.peak, self.active)
        if self.active == 2:
            self.parallel.set()
        try:
            await self.release.wait()
        finally:
            self.active -= 1

    async def serve(self, reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            request, *lines = head.decode("ascii").split("\r\n")
            assert request == "POST /monthly HTTP/1.1"
            headers = dict(line.lower().split(": ", 1) for line in lines if line)
            body = await reader.readexactly(int(headers["content-length"]))
            await self.wait_for_release(json.loads(body))
            writer.write(
                b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\n\r\n"
                b'{"summary":"November report","internal":"do not forward"}'
            )
            await writer.drain()
        finally:
            writer.close()
            await writer.wait_closed()


@pytest_asyncio.fixture
async def reports():
    reports = ReportServer()
    async with asyncio.TaskGroup() as group:

        def respond(reader, writer):
            group.create_task(reports.serve(reader, writer))

        async with await asyncio.start_server(respond, "127.0.0.1", 0) as server:
            reports.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/monthly"
            try:
                yield reports
            finally:
                reports.release.set()


@pytest_asyncio.fixture
async def serve_app():
    """Serve an ASGI app over TCP on a kernel-assigned loopback port."""
    import socket
    from contextlib import asynccontextmanager

    import uvicorn

    @asynccontextmanager
    async def serve(app, path="", *, ws="none"):
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            server = uvicorn.Server(uvicorn.Config(app, log_config=None, access_log=False, ws=ws))
            async with asyncio.TaskGroup() as group:
                group.create_task(server.serve(sockets=[sock]))
                try:
                    async with asyncio.timeout(5):
                        while not server.started:
                            await asyncio.sleep(0.01)
                    yield f"http://127.0.0.1:{sock.getsockname()[1]}{path}"
                finally:
                    server.should_exit = True

    return serve


@pytest_asyncio.fixture
async def serve_mcp(serve_app):
    return lambda app: serve_app(app, "/mcp")


@pytest_asyncio.fixture
async def mcp_reports(serve_mcp):
    from mcp.server import MCPServer

    reports = ReportServer()
    server = MCPServer("reports", log_level=None)

    @server.tool(structured_output=False)
    async def monthly(month: str) -> str:
        await reports.wait_for_release({"month": month})
        return "November report"

    async with serve_mcp(server.streamable_http_app()) as reports.url:
        try:
            yield reports
        finally:
            reports.release.set()


@pytest.fixture
def checkpoint_url():
    url = os.getenv("RELAYNA_TEST_REDIS_URL")
    if not url:
        if os.getenv("RELAYNA_TEST_REQUIRE_LIVE") == "1":
            pytest.fail("Missing disposable checkpoint store")
        pytest.skip("Set RELAYNA_TEST_REDIS_URL for checkpoint recovery")
    return url
