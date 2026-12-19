"""Freeze the public behavior of an ordinary sdk-v1.18.0 handler before adding Bridge."""

import asyncio
import json
from pathlib import Path

import pytest
from fastapi import Depends, FastAPI, HTTPException, Request
from httpx import ASGITransport, AsyncClient

from relayna import RelaynaService
from relayna.contracts import StatusEventEnvelope, TaskEnvelope
from relayna.service import ServiceProfile

RELEASED = json.loads(Path(__file__).with_name("sdk-v1.18.0.json").read_text())
DESCRIPTOR = {
    "version": "1.0",
    "title": "Monthly report",
    "input_schema": {"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
    "actions": [],
}
TASK = {"task_id": "report-1", "payload": {"month": "2026-11"}}
HEADERS = {"x-test-access": "report-1"}


def test_read_released_report_without_broker():
    service = RelaynaService(
        name="report", backend="spooltail", mode="standard", descriptor=DESCRIPTOR, side_effects="read_only"
    )
    assert ServiceProfile.model_validate(RELEASED["profile"] | {"backend": "spooltail"}) == service.profile
    task = TaskEnvelope.model_validate(RELEASED["submission"])
    service.descriptor.validate_submission(task.task_id, task.payload)
    assert RELEASED["receipt"] == {"task_id": task.task_id}
    running, completed = [StatusEventEnvelope.model_validate(event) for event in RELEASED["events"]]
    assert running.task_id == completed.task_id == task.task_id
    assert running.status == "running" and running.meta["bridge"] == {"phase": "requesting"}
    assert completed.status == "completed" and completed.result == {"text": "November report"}


async def require_access(request: Request):
    if request.headers.get("x-test-access") != request.path_params.get("task_id", "report-1"):
        raise HTTPException(403)


async def disconnect_after_status(app):
    # HTTPX buffers an ASGI stream until completion. Deliver an actual disconnect
    # to Starlette while the upstream is still blocked.
    disconnect = asyncio.Event()
    chunks = bytearray()

    async def receive():
        await disconnect.wait()
        return {"type": "http.disconnect"}

    async def send(message):
        if message["type"] == "http.response.start":
            assert message["status"] == 200
        else:
            chunks.extend(message["body"])
            if b"event: status\n" in chunks:
                disconnect.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0", "spec_version": "2.3"},
        "method": "GET",
        "path": "/events/report-1",
        "query_string": b"",
        "headers": [(k.encode(), v.encode()) for k, v in HEADERS.items()],
    }
    await app(scope, receive, send)
    return chunks.decode()


def status_frames(stream):
    events = []
    for frame in stream.split("\n\n"):
        if "event: status\n" in frame:
            fields = dict(line.split(": ", 1) for line in frame.splitlines())
            event = json.loads(fields["data"])
            assert fields["id"] == event["event_id"]
            events.append(event)
    return events


async def check_report(service, handler, reports):
    app = FastAPI()
    app.include_router(service.router(), dependencies=[Depends(require_access)])
    async with (
        asyncio.timeout(15),
        service,
        AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as api,
    ):
        for path in ("relayna/capabilities", "history/report-1", "events/report-1", "status/report-1"):
            assert (await api.get("/" + path)).status_code == 403
        assert (await api.post("/tasks", json=TASK)).status_code == 403
        api.headers.update(HEADERS)
        assert (await api.get("/history/other")).status_code == 403
        profile = (await api.get("/relayna/capabilities")).json()["service_profile"]
        assert profile.pop("backend") == service.profile.backend
        invalid = TASK | {"payload": TASK["payload"] | {"url": "https://other.invalid"}}
        assert (await api.post("/tasks", json=invalid)).status_code == 422
        admission = await api.post("/tasks", json=TASK)
        assert admission.status_code == 202
        assert (await api.post("/tasks", json=TASK)).json() == admission.json()
        changed = TASK | {"payload": {"month": "2026-12"}}
        assert (await api.post("/tasks", json=changed)).status_code == 409
        assert (await api.get("/status/report-1")).status_code == 404
        assert not reports.requests

        async with asyncio.TaskGroup() as group:
            worker = group.create_task(service.run_forever(handler))
            try:
                await reports.started.wait()
                first = await disconnect_after_status(app)
                (running,) = status_frames(first)
                assert running["status"] == "running"
                assert not worker.done()
            finally:
                service.stop()
                reports.release.set()

        # A fresh connection has only the last event ID and the task ID.
        cursor = running["event_id"]
        replay = await api.get("/events/report-1", headers={"Last-Event-ID": cursor})
        assert replay.headers["content-type"].startswith("text/event-stream")
        (terminal,) = status_frames(replay.text)
        assert terminal["event_id"] != cursor
        latest = (await api.get("/status/report-1")).json()
        history = (await api.get("/history/report-1")).json()
        assert latest == {"task_id": "report-1", "event": terminal}
        assert history == {"task_id": "report-1", "count": 2, "events": [running, terminal]}
        assert (await api.get("/history/report-1", params={"after": cursor})).json()["events"] == [terminal]
        assert (await api.get("/history/report-1?after=gone")).status_code == 410
        gap = await api.get("/events/report-1", headers={"Last-Event-ID": "gone"})
        assert "event: gap" in gap.text
        assert not await service.run_once(handler)
        assert reports.requests == [TASK["payload"]]

        # Remove only per-run identity and clock fields from the released responses.
        events = []
        for event in history["events"]:
            assert event["service"] == service.name
            assert event["attempt_id"] == running["attempt_id"]
            assert StatusEventEnvelope.model_validate(event).as_transport_dict() == event
            events.append(
                {k: v for k, v in event.items() if k not in {"attempt_id", "timestamp", "event_id", "service"}}
            )
        snapshot = {"profile": profile, "submission": TASK, "receipt": admission.json(), "events": events}
        assert snapshot == RELEASED


@pytest.mark.asyncio
async def test_portable_report(live, reports):
    service = RelaynaService(name=live, descriptor=DESCRIPTOR, mode="standard", side_effects="read_only")

    async def handle(task: TaskEnvelope, context):
        await context.publish_status(status="running", meta={"bridge": {"phase": "requesting"}})
        async with AsyncClient(trust_env=False) as client:
            response = await client.post(reports.url, json=task.payload)
        await context.publish_status(status="completed", result={"text": response.json()["summary"]})

    await check_report(service, handle, reports)


@pytest.mark.asyncio
async def test_http_bridge_report(live, reports):
    from relayna.bridge import HTTPBridge

    bridge = HTTPBridge(
        name=live,
        descriptor=DESCRIPTOR,
        method="POST",
        url=reports.url,
        side_effects="read_only",
        result_field="summary",
    )
    async with bridge:
        await check_report(bridge.service, bridge.handle, reports)


@pytest.mark.asyncio
async def test_mcp_bridge_report(live, mcp_reports):
    from relayna.bridge import MCPBridge

    bridge = MCPBridge(
        name=live,
        descriptor=DESCRIPTOR,
        server=mcp_reports.url,
        tool="monthly",
        side_effects="read_only",
    )
    async with bridge:
        await check_report(bridge.service, bridge.handle, mcp_reports)
