"""A blocking report endpoint with no knowledge of Relayna or streaming."""

import asyncio
import json
from dataclasses import dataclass, field

import pytest_asyncio


@dataclass
class ReportServer:
    url: str = ""
    requests: list[dict] = field(default_factory=list)
    started: asyncio.Event = field(default_factory=asyncio.Event)
    release: asyncio.Event = field(default_factory=asyncio.Event)

    async def serve(self, reader, writer):
        try:
            head = await reader.readuntil(b"\r\n\r\n")
            request, *lines = head.decode("ascii").split("\r\n")
            assert request == "POST /monthly HTTP/1.1"
            headers = dict(line.lower().split(": ", 1) for line in lines if line)
            body = await reader.readexactly(int(headers["content-length"]))
            self.requests.append(json.loads(body))
            self.started.set()
            await self.release.wait()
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
