"""WebSocket status frames share the portable SSE subscription and cursor."""

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from websockets.asyncio.client import connect
from websockets.exceptions import InvalidStatus

from relayna import RelaynaService
from relayna.bridge import status_websocket_router

SPEC = {"version": "1.0", "title": "Orders", "input_schema": {"type": "object", "properties": {}}, "actions": []}


@pytest.mark.asyncio
async def test_socket_matches_sse(live, serve_app):
    service = RelaynaService(name=live, descriptor=SPEC)
    app = FastAPI()

    async def authorize(socket, task_id):
        return socket.headers.get("authorization") == "Bearer test" and task_id == "visible"

    app.include_router(service.router())
    app.include_router(status_websocket_router(service, authorize=authorize))

    async def work(task, ctx):
        await ctx.publish_status(status="running", message=task.task_id)
        await ctx.publish_status(status="completed", result={"text": "ok"})

    async with (
        asyncio.timeout(15),
        service,
        serve_app(app, ws="websockets-sansio") as url,
        httpx.AsyncClient(base_url=url) as client,
    ):
        base = url.replace("http://", "ws://") + "/ws/"
        auth = {"Authorization": "Bearer test"}
        for task_id in ["other", "visible"]:
            await service.submit(task_id, {})
            while not await service.run_once(work):
                await asyncio.sleep(0.01)
        for task_id, headers in [("visible", {}), ("other", auth)]:
            with pytest.raises(InvalidStatus) as exc:
                async with connect(base + task_id, additional_headers=headers, proxy=None):
                    pytest.fail("unauthorized connection")
            assert exc.value.response.status_code == 403
        async with connect(base + "visible", additional_headers=auth, proxy=None) as ws:
            messages = [json.loads(frame) async for frame in ws]
        assert [msg["event"] for msg in messages] == ["ready", "status", "status"]
        assert all(msg["data"]["task_id"] == "visible" for msg in messages[1:])
        cursor = messages[1]["data"]["event_id"]
        async with connect(base + "visible?after=" + cursor, additional_headers=auth, proxy=None) as ws:
            replay = [json.loads(frame) async for frame in ws]
        sse = await client.get("/events/visible", headers={"Last-Event-ID": cursor})
        events = [
            json.loads(line[6:]) for line in sse.text.splitlines() if line.startswith("data: ") and "task_id" in line
        ]
        assert replay[1:] == messages[2:] and events == [messages[2]["data"]]
        async with connect(base + "visible?after=gone", additional_headers=auth, proxy=None) as ws:
            gap = [json.loads(frame) async for frame in ws]
        assert gap[-1] == {"event": "gap", "data": {"earliest_event_id": cursor}}


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["slow", "closed", "input", "foreign", "gone"])
async def test_bounded_socket(mode):
    from fastapi import WebSocketDisconnect

    finished = asyncio.Event()
    opened = asyncio.Event()

    async def updates(topic, task_id, after):
        opened.set()
        try:
            if mode in ("closed", "input"):
                await asyncio.Future()
            yield SimpleNamespace(kind="status", data={"task_id": "other" if mode == "foreign" else task_id})
        finally:
            finished.set()

    async def read():
        await opened.wait()
        if mode not in ("closed", "input"):
            await asyncio.Future()
        return {"type": "websocket.disconnect" if mode == "closed" else "websocket.receive"}

    async def send(data):
        if mode == "gone":
            raise WebSocketDisconnect
        if mode == "slow":
            await asyncio.Future()

    socket = AsyncMock()
    socket.receive.side_effect = read
    socket.send_json.side_effect = send
    service = SimpleNamespace(name="one", _client=lambda: SimpleNamespace(subscribe=updates))
    with pytest.raises(ValueError):
        status_websocket_router(service, authorize=AsyncMock(), send_timeout_seconds=0)
    route = status_websocket_router(service, authorize=AsyncMock(return_value=True), send_timeout_seconds=0.1).routes[0]
    async with asyncio.timeout(2):
        await route.endpoint(socket, "allowed", None)
    assert finished.is_set()
    if mode in ("closed", "gone"):
        socket.close.assert_not_awaited()
    else:
        socket.close.assert_awaited_once_with(code={"input": 1008, "slow": 1013, "foreign": 1000}[mode])
    if mode == "foreign":
        socket.send_json.assert_awaited_once_with({"event": "error", "data": {"error": "Subscription unavailable"}})
