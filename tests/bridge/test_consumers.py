"""Exercise the Gateway portable_services.rs and Studio federation fixtures at the SDK boundary.

Gateway c413fd1, crates/gateway-api/tests/fixtures/portable_services.rs
Studio 2382e4c, studio/backend/tests/test_studio_federation.py and src/relayna_studio/_portable.py
"""

import asyncio
import json

import httpx
import pytest
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from redis.asyncio import Redis

from relayna.api import CapabilityDocument
from relayna.bridge import RedisCheckpointStore, SSEBridge

PROFILE = {
    "version": "1.0",
    "mode": "standard",
    "title": "Portable",
    "description": "Process text",
    "input_schema": {"type": "object", "properties": {"text": {"type": "string"}}, "required": ["text"]},
    "side_effects": "read_only",
    "output": "text",
    "cancellation": True,
}


@pytest.mark.asyncio
async def test_gateway_and_studio_contracts(live, checkpoint_url, serve_app):
    feed = FastAPI()

    @feed.get("/read")
    async def read(text: str):
        return Response(f"event: delta\ndata: {text}\n\nevent: done\ndata:\n\n", media_type="text/event-stream")

    task_id = live + "~job"

    async def authorize(request: Request):
        if (
            request.headers.get("authorization") != "Bearer fixture"
            or request.path_params.get("task_id", task_id) != task_id
        ):
            raise HTTPException(403)

    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as redis, serve_app(feed, "/read") as url:
        bridge = SSEBridge(
            name=live,
            side_effects="read_only",
            url=url,
            checkpoints=RedisCheckpointStore(redis),
            deployment="test",
            operation_version="1",
            cancellation=True,
            descriptor={k: PROFILE[k] for k in ["version", "title", "description", "input_schema"]} | {"actions": []},
        )
        api = FastAPI()
        api.include_router(bridge.service.router(), dependencies=[Depends(authorize)])
        async with (
            bridge,
            bridge.service as service,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=api), base_url="http://fixture") as client,
        ):
            routes = ["/relayna/capabilities", f"/status/{task_id}", f"/history/{task_id}", f"/events/{task_id}"]
            for path in routes:
                assert (await client.get(path)).status_code == 403
            client.headers["authorization"] = "Bearer fixture"
            document = (await client.get(routes[0])).json()
            capabilities = CapabilityDocument.model_validate(document)
            assert document["service_profile"] == PROFILE | {"backend": capabilities.topology_kind}
            flags = {"relayna.service.v1", "relayna.task_history.v1", "relayna.cancel.v1"}
            if capabilities.topology_kind == "spooltail":
                flags |= {"spooltail.task_history.v1", "spooltail.broker.v1", "spooltail.cancel.v1"}
            assert set(capabilities.feature_flags) == flags and not document.get("interaction")
            response = await client.post("/tasks", json={"task_id": task_id, "payload": {"text": "A"}})
            assert response.status_code == 202 and response.json() == {"task_id": task_id}
            while not await service.run_once(bridge.handle):
                await asyncio.sleep(0.01)
            for path in routes[1:]:
                assert (await client.get(path.replace(task_id, "unknown"))).status_code == 403
            current = (await client.get(routes[1])).json()
            first, last = (await client.get(routes[2])).json()["events"]
            assert current == {"task_id": task_id, "event": last}
            assert first["meta"]["bridge"]["delta"] == last["result"]["text"] == "A"
            assert first["task_id"] == last["task_id"] == task_id
            cursor = first["event_id"]
            for after, events in [(cursor, [last]), (last["event_id"], [])]:
                page = (await client.get(routes[2], params={"after": after})).json()
                assert page == {"task_id": task_id, "count": len(events), "events": events}
            response = await client.get(routes[3], headers={"Last-Event-ID": cursor})
            assert response.headers["content-type"].startswith("text/event-stream")
            assert [
                json.loads(line[6:])
                for line in response.text.splitlines()
                if line.startswith("data: ") and "task_id" in line
            ] == [last]
