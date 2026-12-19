"""Resume a broken SSE feed and reconnect a WebSocket reader on a loopback server."""

import asyncio
import json
import os
import socket
from secrets import compare_digest, token_urlsafe
from urllib.parse import urlencode
from uuid import uuid4

import uvicorn
from fastapi import FastAPI, Header, Query, Response, WebSocket
from redis.asyncio import Redis
from websockets.asyncio.client import connect

from relayna.bridge import RedisCheckpointStore, SSEBridge, status_websocket_router
from relayna.consumer import RetryPolicy


async def feed(month: str = Query(pattern=r"^[0-9]{4}-[0-9]{2}$"), last_event_id: str | None = Header(None)):
    # Simulate an upstream disconnect. Only the resumed request receives "done".
    if last_event_id is None:
        body = "id: 1\nevent: delta\ndata: Report for\n\n"
    elif last_event_id == "1":
        body = f"id: 2\nevent: delta\ndata:  {month}\n\nevent: done\ndata:\n\n"
    else:
        return Response(status_code=400)
    return Response(body, media_type="text/event-stream")


async def follow(url: str, authorization: str):
    after = ""
    while True:
        query = "?" + urlencode({"after": after}) if after else ""
        async with connect(url + query, additional_headers={"Authorization": authorization}, proxy=None) as ws:
            async for message in ws:
                frame = json.loads(message)
                if frame["event"] == "ready":
                    continue
                if frame["event"] == "gap":
                    raise RuntimeError("Cursor expired. Recover from task history.")
                status = frame["data"]
                if status["status"] == "completed":
                    print("Completed:", status["result"]["text"])
                    return
                if status["status"] in ("failed", "cancelled"):
                    raise RuntimeError(status["status"])
                progress = status.get("meta", {}).get("bridge", {})
                if progress.get("phase") == "streaming":
                    print(f"Delta {progress['sequence']}: {progress['delta']!r}")
                    if not after:
                        # Deliberately close the reader. This cursor belongs to Relayna.
                        after = status["event_id"]
                        print("Reconnecting after delta 1")
                        break
            else:
                raise RuntimeError("Socket closed before the task completed")


async def main():
    task_id = uuid4().hex
    authorization = f"Bearer {token_urlsafe()}"

    async def authorize(ws: WebSocket, requested: str) -> bool:
        supplied = ws.headers.get("authorization", "").encode()
        return requested == task_id and compare_digest(supplied, authorization.encode())

    # One local server hosts both sides of the demo. Use the real feed URL in a worker.
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        address = f"127.0.0.1:{listener.getsockname()[1]}"
        async with Redis.from_url(os.environ["BRIDGE_REDIS_URL"], socket_timeout=5) as db:
            bridge = SSEBridge(
                name=os.getenv("BRIDGE_NAME", "stream-report"),
                descriptor={
                    "version": "1.0",
                    "title": "Live report",
                    "input_schema": {
                        "type": "object",
                        "properties": {"month": {"type": "string"}},
                        "required": ["month"],
                    },
                    "actions": [],
                },
                deployment="demo",
                operation_version="1",
                checkpoints=RedisCheckpointStore(db),
                side_effects="read_only",
                url=f"http://{address}/feed",
                resume=True,
                retry_policy=RetryPolicy(max_retries=2, delay_ms=250),
            )
            service = bridge.service
            app = FastAPI()
            app.get("/feed")(feed)
            app.include_router(status_websocket_router(service, authorize=authorize))
            server = uvicorn.Server(uvicorn.Config(app, ws="websockets-sansio", log_level="warning"))
            async with asyncio.timeout(30), service, bridge, asyncio.TaskGroup() as group:
                group.create_task(server.serve(sockets=[listener]))
                try:
                    while not server.started:
                        await asyncio.sleep(0.01)
                    group.create_task(service.run_forever(bridge.handle))
                    await service.submit(task_id, {"month": "2026-11"})
                    print("Submitted", task_id)
                    await follow(f"ws://{address}/ws/{task_id}", authorization)
                finally:
                    server.should_exit = True
                    service.stop()


if __name__ == "__main__":
    asyncio.run(main())
