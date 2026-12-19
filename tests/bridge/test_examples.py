"""Run the Bridge tutorial commands from a checkout against the selected SDK installation."""

import asyncio
import os
import runpy
import sys
from pathlib import Path

import httpx
import pytest
from fastapi import FastAPI

ROOT = Path(__file__).resolve().parents[2]


async def run_example(name, **settings):
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-I",
        f"examples/bridge_{name}.py",
        cwd=ROOT,
        env=os.environ | settings,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        async with asyncio.timeout(40):
            stdout, stderr = await process.communicate()
    finally:
        if process.returncode is None:
            process.kill()
            await process.wait()
    assert process.returncode == 0, stderr.decode()
    return stdout.decode().splitlines()


@pytest.mark.asyncio
async def test_import_example():
    assert await run_example("config") == [
        "report.yaml and report.openapi.yaml describe the same POST",
        'Validated input: {"month": "2026-11"}',
    ]


@pytest.mark.asyncio
async def test_stream_and_reconnect_example(live, checkpoint_url):
    output = await run_example("stream", BRIDGE_NAME=live, BRIDGE_REDIS_URL=checkpoint_url)
    assert output[0].startswith("Submitted ")
    assert output[1:] == [
        "Delta 1: 'Report for'",
        "Reconnecting after delta 1",
        "Delta 2: ' 2026-11'",
        "Completed: Report for 2026-11",
    ]


@pytest.mark.asyncio
async def test_tasks_example(live, checkpoint_url, serve_app):
    reports = FastAPI()
    calls = []

    @reports.post("/monthly")
    async def monthly(payload: dict):
        calls.append(payload)
        return {"summary": f"Report for {payload['month']}"}

    async with serve_app(reports, "/monthly") as url:
        output = await run_example("tasks", BRIDGE_NAME=live, BRIDGE_REDIS_URL=checkpoint_url, REPORT_URL=url)
    assert calls == [{"month": "2026-11"}]
    assert output[0].startswith("Created MCP task ")
    assert output[-1] == "Completed: Report for 2026-11"


def test_import_example_detects_schema_drift(monkeypatch):
    read_text = Path.read_text

    def read_schema(path, **kwargs):
        source = read_text(path, **kwargs)
        return source.replace("maxLength: 7", "maxLength: 6") if path.name == "report.yaml" else source

    monkeypatch.setattr(Path, "read_text", read_schema)
    with pytest.raises(ValueError, match="profiles differ"):
        runpy.run_path(str(ROOT / "examples/bridge_config.py"), run_name="__main__")


@pytest.mark.asyncio
async def test_demo_feed_rejects_unrecognized_cursor():
    feed = runpy.run_path(str(ROOT / "examples/bridge_stream.py"))["feed"]
    response = await feed("2026-11", last_event_id="99")
    assert response.status_code == 400


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("message", "error"),
    [
        ({"result": {"capabilities": {"extensions": {}}}}, "does not offer MCP Tasks"),
        ({"error": {"code": -32602}}, "-32602"),
    ],
)
async def test_demo_agent_stops_before_submission(message, error):
    agent = runpy.run_path(str(ROOT / "examples/bridge_tasks.py"))["agent"]

    def discovery(request):
        assert request.headers["MCP-Method"] == "server/discover"
        return httpx.Response(200, json=message)

    async with httpx.AsyncClient(transport=httpx.MockTransport(discovery), base_url="http://demo") as client:
        with pytest.raises(RuntimeError, match=error):
            await agent(client)
