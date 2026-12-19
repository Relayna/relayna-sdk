"""Verify the MCP worker against a handshake-era HTTP server and the official client."""

import asyncio
import sys
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx2
import pytest
import pytest_asyncio
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

from relayna.bridge import MCPBridge
from relayna.bridge._base import BridgeFailure
from relayna.consumer import RetryPolicy
from relayna.contracts import TaskEnvelope

SCHEMA = {"type": "object", "properties": {"sku": {"type": "string"}}, "required": ["sku"]}
TOOL = {"name": "stock", "inputSchema": SCHEMA}
RESULT = {"content": [{"type": "text", "text": "in stock"}]}


def stock(**changes):
    options = {
        "name": "inventory",
        "descriptor": {"version": "1.0", "title": "Stock", "input_schema": SCHEMA, "actions": []},
        "tool": "stock",
        "server": "https://stock.invalid/mcp",
        "side_effects": "read_only",
        "backend": "spooltail",
        "timeout_seconds": 5,
    }
    return MCPBridge(**(options | changes))


async def invoke(bridge, retries=0):
    context = SimpleNamespace(publish_status=AsyncMock(), max_retries=retries, retry_attempt=0)
    task = TaskEnvelope(task_id="t", payload={"sku": "42", "parent_task_id": "source", "parent_revision": 1})
    await bridge.handle(task, context)
    return context.publish_status.await_args.kwargs


def failure(code):
    return {"status": "failed", "meta": {"bridge": {"code": code}}}


@pytest_asyncio.fixture
async def legacy(serve_mcp):
    state = SimpleNamespace(
        pages={None: {"tools": [TOOL]}},
        result=RESULT,
        response=None,
        calls=[],
        methods=[],
        sessions=0,
        closed=[],
        headers=[],
        called=asyncio.Event(),
        gate=None,
    )
    app = FastAPI()

    @app.api_route("/mcp", methods=["POST", "GET", "DELETE"])
    async def rpc(request: Request):
        state.headers.append(request.headers)
        if request.method == "DELETE":
            state.closed.append(request.headers.get("mcp-session-id"))
            return Response(status_code=200)
        if request.method == "GET":
            return Response(status_code=405)

        msg = await request.json()
        method = msg["method"]
        state.methods.append(method)
        if method.startswith("notifications/"):
            return Response(status_code=202)
        envelope = {"jsonrpc": "2.0", "id": msg["id"]}
        if method == "initialize":
            state.sessions += 1
            result = {
                "protocolVersion": "2025-06-18",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "warehouse", "version": "1"},
            }
            return JSONResponse(envelope | {"result": result}, headers={"Mcp-Session-Id": f"session-{state.sessions}"})
        if method == "tools/list":
            return envelope | {"result": state.pages[msg.get("params", {}).get("cursor")]}
        if method == "tools/call":
            state.calls.append(msg["params"])
            state.called.set()
            if state.gate:
                await state.gate.wait()
            if state.response:
                return state.response
            if state.result is not None:
                return envelope | {"result": state.result}
        return envelope | {"error": {"code": -32601, "message": "private-error"}}

    async with serve_mcp(app) as state.url:
        try:
            yield state
        finally:
            if state.gate:
                state.gate.set()


@pytest.mark.parametrize(
    "changes",
    [
        {"tool": ""},
        {"tool": "not a name"},
        {"server": "http://remote.invalid"},
        {"max_result_bytes": 0},
        {"headers": {"X-Key": "bad"}},
        {"side_effects": "external"},
    ],
)
def test_configuration(changes):
    with pytest.raises(ValueError):
        stock(**changes)


@pytest.mark.asyncio
async def test_base_install_allows_api_without_worker_extra(monkeypatch):
    monkeypatch.setitem(sys.modules, "relayna.bridge._mcp_client", None)
    bridge = stock()
    assert bridge.service.router()
    with pytest.raises(ImportError, match=r"relayna\[bridge-mcp\]"):
        async with bridge:
            pytest.fail("missing dependencies")


@pytest.mark.asyncio
async def test_legacy_session_headers_pagination_and_drift(legacy):
    provider = Mock(return_value={"Authorization": "Bearer private-test"})
    bridge = stock(server=legacy.url, headers=provider)
    assert not provider.called
    assert legacy.url not in bridge.service.profile.model_dump_json()
    assert await invoke(bridge) == failure("worker_unavailable")
    legacy.pages = {
        None: {"tools": [TOOL | {"name": "other"}], "nextCursor": "page2"},
        "page2": {"tools": [TOOL | {"inputSchema": SCHEMA | {"title": "Unrelated title"}}]},
    }
    async with bridge:
        with pytest.raises(RuntimeError, match="already open"):
            async with bridge:
                pytest.fail("opened twice")
        assert await invoke(bridge) == {"status": "completed", "result": {"text": "in stock"}}
        legacy.pages["page2"] = {"tools": [TOOL | {"inputSchema": SCHEMA | {"required": []}}]}
        assert await invoke(bridge, retries=2) == failure("schema_mismatch")
    assert legacy.methods.count("tools/list") == 4
    assert legacy.sessions == 2
    assert legacy.closed == ["session-1", "session-2"]
    assert len(legacy.calls) == 1
    assert legacy.calls[0]["arguments"] == {"sku": "42"}
    assert legacy.calls[0]["name"] == "stock"
    assert all(h["authorization"] == "Bearer private-test" for h in legacy.headers)
    provider.assert_called_once_with()
    assert await invoke(bridge) == failure("worker_unavailable")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("page", "code"),
    [
        ({"tools": []}, "tool_not_found"),
        ({"tools": [TOOL, TOOL]}, "ambiguous_tool"),
        ({"tools": [], "nextCursor": "repeat"}, "discovery_limit"),
        ({"tools": [TOOL | {"annotations": {"readOnlyHint": False}}]}, "unsafe_tool"),
        ({"tools": [TOOL | {"annotations": {"destructiveHint": True}}]}, "unsafe_tool"),
        ({"tools": [TOOL | {"inputSchema": SCHEMA | {"properties": {"sku": {"type": "object"}}}}]}, "schema_mismatch"),
        ({"tools": [TOOL | {"inputSchema": SCHEMA | {"properties": {"sku": {"type": "integer"}}}}]}, "schema_mismatch"),
        ({"tools": [TOOL | {"outputSchema": SCHEMA}]}, "unsupported_result"),
    ],
)
async def test_no_invocation_without_a_safe_matching_tool(legacy, page, code):
    legacy.pages = {None: page, "repeat": page}
    async with stock(server=legacy.url) as bridge:
        assert await invoke(bridge, retries=1) == failure(code)
    assert not legacy.calls
    assert legacy.closed == ["session-1"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("result", "code"),
    [
        (None, "protocol_error"),
        ({"isError": True, "content": [{"type": "text", "text": "private-error"}]}, "tool_error"),
        (RESULT | {"structuredContent": {"secret": 1}}, "unsupported_result"),
        ({"content": RESULT["content"] * 2}, "unsupported_result"),
        ({"content": [{"type": "image", "data": "YWJj", "mimeType": "image/png"}]}, "unsupported_result"),
        ({"content": [{"type": "text", "text": "💡💡💡"}]}, "response_too_large"),
        ({"content": [{"type": "text", "text": "a" * 1_048_576}]}, "response_too_large"),
    ],
)
async def test_bad_result_never_leaks_or_retries(legacy, result, code):
    legacy.result = result
    async with stock(server=legacy.url, max_result_bytes=10) as bridge:
        assert await invoke(bridge, retries=1) == failure(code)
    assert len(legacy.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "code"), [(404, "upstream_unavailable"), (503, "upstream_unavailable"), (307, "upstream_rejected")]
)
async def test_session_loss_and_http_failures(legacy, status, code):
    legacy.response = Response(status_code=status, headers={"Location": "/mcp"})
    async with stock(server=legacy.url) as bridge:
        if status != 307:
            with pytest.raises(BridgeFailure, match=code):
                await invoke(bridge, retries=1)
        assert await invoke(bridge) == failure(code)
        legacy.response = None
        assert (await invoke(bridge))["status"] == "completed"
    assert len(legacy.calls) == (2 if status == 307 else 3)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("exc", "code"), [(httpx2.ConnectError, "upstream_unavailable"), (httpx2.ConnectTimeout, "timeout")]
)
async def test_network_error_is_safe_to_retry(monkeypatch, exc, code):
    call = AsyncMock(side_effect=exc("private-transport-details"))
    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", call)
    async with stock() as bridge:
        assert await invoke(bridge) == failure(code)
        with pytest.raises(BridgeFailure, match=code) as error:
            await invoke(bridge, retries=1)
        assert error.value.__context__ is None
    assert call.await_count == 2


@pytest.mark.asyncio
async def test_cancellation_releases_session(legacy):
    legacy.gate = asyncio.Event()
    async with asyncio.timeout(8), stock(server=legacy.url) as bridge:
        work = asyncio.create_task(invoke(bridge))
        await legacy.called.wait()
        work.cancel()
        with pytest.raises(asyncio.CancelledError):
            await work
        assert legacy.closed == ["session-1"]


@pytest.mark.asyncio
async def test_tool_deadline_terminates_session(legacy, monkeypatch):
    # Keep the original POST blocked while DELETE is in flight. A second read
    # timeout on the POST used to cancel the transport during session cleanup.
    send = httpx2.AsyncHTTPTransport.handle_async_request
    cleanup_timeouts = []

    async def slow_delete(transport, request):
        if request.method == "DELETE":
            cleanup_timeouts.append(request.extensions["timeout"])
            await asyncio.sleep(0.25)
        return await send(transport, request)

    monkeypatch.setattr(httpx2.AsyncHTTPTransport, "handle_async_request", slow_delete)
    legacy.gate = asyncio.Event()
    async with asyncio.timeout(6), stock(server=legacy.url, timeout_seconds=1) as bridge:
        assert await invoke(bridge) == failure("timeout")
        assert len(legacy.calls) == 1
        assert cleanup_timeouts == [httpx2.Timeout(5).as_dict()]
        assert legacy.closed == ["session-1"]


@pytest.mark.asyncio
async def test_example(live, serve_mcp, monkeypatch, capsys):
    import runpy
    from pathlib import Path

    example = runpy.run_path(str(Path(__file__).resolve().parents[2] / "examples/bridge_mcp.py"))
    async with serve_mcp(example["create_server"]()) as url:
        monkeypatch.setenv("BRIDGE_NAME", live)
        monkeypatch.setenv("REPORT_MCP_SERVER", url)
        await example["main"]()
    assert "Report for 2026-11" in capsys.readouterr().out


@pytest.mark.asyncio
async def test_interruption_before_commit_gets_fresh_session(live, legacy):
    bridge = stock(
        name=live, backend=None, server=legacy.url, lease_ms=1500, retry_policy=RetryPolicy(max_retries=1, delay_ms=5)
    )
    service = bridge.service
    pending = asyncio.Event()

    async def interrupted(task, context):
        await bridge.handle(task, context)
        pending.set()
        await asyncio.Future()

    async def process(handler):
        while not await service.run_once(handler):
            await asyncio.sleep(0.02)

    async with asyncio.timeout(15), service, bridge:
        await service.submit("repeat", {"sku": "42"})
        async with asyncio.TaskGroup() as group:
            worker = group.create_task(process(interrupted))
            await pending.wait()
            worker.cancel()
        assert (await service.latest("repeat")).event["status"] == "running"
        await process(bridge.handle)
        assert (await service.latest("repeat")).event["result"] == {"text": "in stock"}
    assert len(legacy.calls) == 2
    assert legacy.closed == ["session-1", "session-2"]
