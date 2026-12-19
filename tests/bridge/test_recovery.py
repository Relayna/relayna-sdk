"""Exercise real worker loss and late settlement against disposable Bridge backends."""

import asyncio
import json
import sys
from pathlib import Path
from unittest.mock import patch

import httpx
import pytest
from fastapi import FastAPI

from relayna._portable_types import StaleLeaseError
from relayna.bridge import HTTPBridge, MCPBridge
from relayna.consumer import RetryPolicy

DESCRIPTOR = {
    "version": "1.0",
    "title": "Report",
    "input_schema": {"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
    "actions": [],
}
MONTH = {"month": "2026-11"}


def report(name, url, adapter):
    options = {
        "name": name,
        "descriptor": DESCRIPTOR,
        "side_effects": "read_only",
        "cancellation": True,
        "lease_ms": 1500,
        "retry_policy": RetryPolicy(max_retries=1, delay_ms=10),
    }
    if adapter == "mcp":
        return MCPBridge(server=url, tool="monthly", **options)
    return HTTPBridge(url=url, method="POST", result_field="summary", **options)


async def process(bridge):
    while not await bridge.service.run_once(bridge.handle):
        await asyncio.sleep(0.02)


async def paused_worker(name, url, adapter):
    """Run in a child interpreter. Pause only after the worker has stopped lease renewal."""
    bridge = report(name, url, adapter)
    async with bridge.service, bridge:
        backend = bridge.service._client()
        complete = backend.complete

        async def wait_before_commit(lease, topic, event, **kwargs):
            print(json.dumps(event), flush=True)
            await asyncio.to_thread(sys.stdin.buffer.read, 1)
            return await complete(lease, topic, event, **kwargs)

        with patch.object(backend, "complete", wait_before_commit), pytest.raises(StaleLeaseError):
            await process(bridge)


if __name__ == "__main__":
    asyncio.run(paused_worker(*sys.argv[1:]))


@pytest.fixture(params=["http", "mcp"])
def upstream(request):
    fixture = "mcp_reports" if request.param == "mcp" else "reports"
    return request.param, request.getfixturevalue(fixture)


def api(service):
    app = FastAPI()
    app.include_router(service.router())
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
@pytest.mark.parametrize("loss", ["kill", "late"])
async def test_recover_uncommitted_result(live, upstream, loss):
    adapter, server = upstream
    server.release.set()
    replacement = report(live, server.url, adapter)
    service = replacement.service
    async with asyncio.timeout(30), service, replacement, api(service) as client:
        await service.submit("report", MONTH)
        worker = await asyncio.create_subprocess_exec(
            sys.executable,
            "-I",
            str(Path(__file__).resolve()),
            live,
            server.url,
            adapter,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
        )
        try:
            pending = json.loads(await worker.stdout.readline())
            assert pending["status"] == "completed"
            assert pending["result"] == {"text": "November report"}
            assert server.requests == [MONTH]
            first = (await service.latest("report")).event
            assert first["status"] == "running" and first["attempt_id"] == pending["attempt_id"]
            if loss == "kill":
                worker.kill()
                assert await worker.wait() != 0
            await process(replacement)
            if loss == "late":
                # Release the old completion after its replacement has committed.
                worker.stdin.write(b"1")
                await worker.stdin.drain()
                assert await worker.wait() == 0
        finally:
            if worker.returncode is None:
                worker.kill()
                await worker.wait()
            worker.stdin.close()

        latest = (await service.latest("report")).event
        history = (await client.get("/history/report")).json()["events"]
        assert [event["status"] for event in history] == ["running", "running", "completed"]
        assert history[0] == first and history[-1] == latest
        assert latest["result"] == pending["result"]
        assert first["attempt_id"] != latest["attempt_id"] == history[1]["attempt_id"]
        assert latest["event_id"] != pending["event_id"]
        replay = await client.get("/events/report", headers={"Last-Event-ID": first["event_id"]})
        assert replay.status_code == 200
        ids = [line.removeprefix("id: ") for line in replay.text.splitlines() if line.startswith("id: ")]
        assert ids == [event["event_id"] for event in history[1:]]
        assert server.requests == [MONTH, MONTH]


@pytest.mark.asyncio
async def test_cancel_before_dispatch_and_during_io_are_service_scoped(live, upstream):
    adapter, server = upstream
    active = report(live, server.url, adapter)
    queued = report(live + "other", server.url, adapter)
    async with (
        asyncio.timeout(20),
        active.service,
        queued.service,
        active,
        queued,
        api(active.service) as first,
        api(queued.service) as second,
        asyncio.TaskGroup() as workers,
    ):
        await active.service.submit("same", MONTH)
        await queued.service.submit("same", {"month": "2026-12"})
        worker = workers.create_task(process(active))
        await server.started.wait()
        # An uncertain retry while the first request is still in flight.
        assert await active.service.submit("same", MONTH) == "same"
        assert (await second.post("/tasks/same/cancel")).status_code == 202
        await process(queued)
        assert (await queued.service.latest("same")).event["status"] == "cancelled"
        assert (await active.service.latest("same")).event["status"] == "running"
        assert (await first.post("/tasks/same/cancel")).status_code == 202
        await worker
        assert await cancelled_status(first) == ["running", "cancelled"]
        assert await cancelled_status(second) == ["cancelled"]
    assert server.requests == [MONTH]


async def cancelled_status(client):
    history = (await client.get("/history/same")).json()["events"]
    assert "result" not in history[-1]
    return [event["status"] for event in history]


@pytest.mark.asyncio
async def test_worker_count_bounds_parallel_requests(live, upstream):
    adapter, server = upstream
    first, second = [report(live, server.url, adapter) for _ in range(2)]
    months = ["2026-10", "2026-11", "2026-12"]
    async with (
        asyncio.timeout(20),
        first.service,
        second.service,
        first,
        second,
        asyncio.TaskGroup() as workers,
    ):
        for month in months:
            await first.service.submit(month, {"month": month})
        for bridge in (first, second):
            workers.create_task(bridge.service.run_forever(bridge.handle))
        try:
            await server.parallel.wait()
            assert len(server.requests) == 2
            server.release.set()
            for month in months:
                while not (record := await first.service.latest(month)) or record.event["status"] == "running":
                    await asyncio.sleep(0.02)
                assert record.event["status"] == "completed"
        finally:
            first.service.stop()
            second.service.stop()
            server.release.set()
    assert server.peak == 2
    assert sorted(request["month"] for request in server.requests) == months
