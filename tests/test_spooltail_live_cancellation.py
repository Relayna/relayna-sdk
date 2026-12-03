from __future__ import annotations

import asyncio
import json
import os
import sys
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from relayna.spooltail import SpooltailProcessProfile, SpooltailTaskConsumer, create_spooltail_status_router

_BROKER_TARGET = os.environ.get("SPOOLTAIL_TEST_TARGET")
_BROKER_WEBSOCKET = os.environ.get("SPOOLTAIL_TEST_WS_URL")
pytestmark = pytest.mark.skipif(
    not (_BROKER_TARGET and _BROKER_WEBSOCKET and os.name == "posix"), reason="requires the Spooltail preview and POSIX"
)

_PROGRAM = """
import json, os, pathlib, signal, sys, time

task = json.load(sys.stdin)
if not task['payload'].get('wait'):
    print(json.dumps({'received': True}))
    sys.exit(0)
signal.signal(signal.SIGTERM, signal.SIG_IGN)
pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
while True:
    time.sleep(0.01)
"""


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["hard", "auto"])
async def test_broker_persists_cancellation_mode_and_worker_confirms_process_exit(tmp_path, mode):
    native = pytest.importorskip("relayna_spooltail")
    prefix = uuid4().hex
    task_topic, status_topic, cancel_topic = (f"{prefix}.{suffix}" for suffix in ("work", "status", "cancel"))
    ready = tmp_path / "pid"
    async with native.SpooltailClient(_BROKER_TARGET, tls=False) as client:
        app = FastAPI()
        app.include_router(
            create_spooltail_status_router(
                get_client=lambda: client,
                task_topic=task_topic,
                status_topic=status_topic,
                cancel_topic=cancel_topic,
                cancel_modes=("graceful", "hard", "auto"),
                spooltail_ws_url=_BROKER_WEBSOCKET,
                service="preview",
            )
        )
        worker = SpooltailTaskConsumer(
            client=client,
            profile=SpooltailProcessProfile(sys.executable, ("-c", _PROGRAM, str(ready))),
            task_topic=task_topic,
            status_topic=status_topic,
            cancel_topic=cancel_topic,
            cancel_grace_seconds=0.03,
            cancel_check_seconds=0.01,
        )
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            assert (await http.post("/tasks/unknown/cancel", json={"mode": mode})).status_code == 404
            assert (await http.post("/tasks", json={"task_id": "active", "payload": {"wait": True}})).status_code == 202
            running = asyncio.create_task(worker.run_once())
            try:
                async with asyncio.timeout(5):
                    while not ready.exists() or not (pid := ready.read_text()):
                        await asyncio.sleep(0.01)
                    response = await http.post("/tasks/active/cancel", json={"mode": mode})
                    assert response.status_code == 202 and response.json() == {"task_id": "active"}
                    assert await running
            finally:
                if not running.done():
                    running.cancel()
                    await asyncio.gather(running, return_exceptions=True)

            with pytest.raises(ProcessLookupError):
                os.kill(int(pid), 0)
            record = await client.latest(cancel_topic, "active")
            assert record.event == {"task_id": "active", "event_id": "cancel", "payload": {"mode": mode}}
            assert (await http.post("/tasks/active/cancel", json={"mode": mode})).status_code == 202
            assert (await http.post("/tasks/active/cancel")).status_code == 409
            terminal = (await http.get("/status/active")).json()["event"]
            assert terminal["status"] == "cancelled"
            async with asyncio.timeout(5):
                response = await http.get("/events/active")
            events = [
                json.loads(line.removeprefix("data: "))
                for line in response.text.splitlines()
                if line.startswith("data: ")
            ]
            assert events[-1] == terminal

            assert (await http.post("/tasks", json={"task_id": "queued", "payload": {}})).status_code == 202
            assert (await http.post("/tasks/queued/cancel")).status_code == 202
            assert await worker.run_once()
            assert (await http.get("/status/queued")).json()["event"]["status"] == "cancelled"

            assert (await http.post("/tasks", json={"task_id": "next", "payload": {}})).status_code == 202
            assert await worker.run_once()
            result = (await http.get("/status/next")).json()["event"]
            assert result["status"] == "completed" and result["result"] == {"received": True}
