"""Check mapping, failure classification and real worker settlement for HTTPBridge."""

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import httpx
import pytest

from relayna.bridge import HTTPBridge
from relayna.consumer import RetryPolicy
from relayna.contracts import TaskEnvelope

DESCRIPTOR = {
    "version": "1.0",
    "title": "Stock",
    "input_schema": {
        "type": "object",
        "properties": {"sku": {"type": "string"}, "count": {"type": "integer"}, "pending": {"type": "boolean"}},
        "required": ["sku"],
    },
    "actions": [],
}


def stock(**kwargs):
    settings = {
        "name": "stock",
        "backend": "spooltail",
        "descriptor": DESCRIPTOR,
        "side_effects": "read_only",
        "method": "GET",
        "url": "https://stock.invalid/private-path",
    }
    return HTTPBridge(**(settings | kwargs))


@pytest.mark.parametrize(
    "change",
    [
        {"side_effects": "external"},
        {"method": "DELETE"},
        {"descriptor": DESCRIPTOR | {"actions": [{"name": "approve"}]}},
        {"result_field": ""},
        {"headers": {"Authorization": "secret"}},
        {"timeout_seconds": float("nan")},
        {"timeout_seconds": 0},
        {"timeout_seconds": True},
        {"max_response_bytes": 0},
        {"max_response_bytes": 131073},
        {"lease_ms": 0},
        {"retry_policy": RetryPolicy(max_retries=-1)},
        {"retry_policy": RetryPolicy(retry_priority_step=1)},
        *[
            {"url": u}
            for u in (
                "/relative",
                "http://stock.invalid",
                "https://user:secret@stock.invalid",
                "https://stock.invalid:bad",
                "https://stock.invalid:65536",
                "https://stock.invalid?q=secret",
                "https://stock.invalid/#secret",
            )
        ],
    ],
)
def test_bad_configuration(change):
    with pytest.raises(ValueError) as error:
        stock(**change)
    assert "secret" not in str(error.value)


@pytest.fixture
def send(monkeypatch):
    call = AsyncMock()
    monkeypatch.setattr(httpx.AsyncHTTPTransport, "handle_async_request", call)
    return call


async def invoke(bridge, *, task=None, retries=0, attempt=0):
    context = SimpleNamespace(publish_status=AsyncMock(), retry_attempt=attempt, max_retries=retries)
    await bridge.handle(task or TaskEnvelope(task_id="t", payload={"sku": "42"}), context)
    return [call.kwargs for call in context.publish_status.await_args_list]


@pytest.mark.asyncio
@pytest.mark.parametrize("method", ["GET", "POST"])
async def test_mapping_and_worker_credentials(method, send, caplog):
    caplog.set_level(logging.DEBUG)
    credentials = Mock(return_value={"Authorization": "Bearer private-token", "X-Account": "acme"})
    bridge = stock(method=method, headers=credentials, timeout_seconds=80)
    assert not credentials.called
    assert bridge.service.profile.mode == "standard"
    assert "stock.invalid" not in bridge.service.profile.model_dump_json()
    payload = {"sku": "a&url=https://other.invalid", "count": 4, "pending": False}
    task = TaskEnvelope(task_id="t", payload=payload | {"parent_task_id": "source", "parent_revision": 1})
    send.return_value = httpx.Response(200, text="café")
    async with bridge:
        with pytest.raises(RuntimeError):
            async with bridge:
                pytest.fail("Cannot share an open worker")
        events = await invoke(bridge, task=task)
    credentials.assert_called_once_with()
    assert events == [
        {"status": "running", "meta": {"bridge": {"phase": "requesting"}}},
        {"status": "completed", "result": {"text": "café"}},
    ]
    (request,) = send.await_args.args
    assert request.url.host == "stock.invalid"
    assert request.headers["authorization"] == "Bearer private-token"
    assert request.headers["x-account"] == "acme"
    assert request.headers["accept-encoding"] == "identity"
    assert request.extensions["timeout"]["connect"] == 10
    if method == "GET":
        assert not request.content
        assert dict(request.url.params) == {"sku": payload["sku"], "count": "4", "pending": "false"}
    else:
        assert not request.url.query
        assert json.loads(request.content) == payload
    assert (await invoke(bridge))[-1]["meta"]["bridge"]["code"] == "worker_unavailable"
    assert send.await_count == 1
    for private in ("private-token", "private-path", "other.invalid"):
        assert private not in caplog.text + str(events)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "headers",
    [
        lambda: {"Host": "secret"},
        lambda: {"Authorization": "secret\r\nInjected: true"},
        lambda: {"X-Key\n": "secret"},
        Mock(side_effect=RuntimeError("secret")),
    ],
)
async def test_invalid_credentials_are_private(headers):
    with pytest.raises(ValueError, match="Cannot load") as error:
        async with stock(headers=headers):
            pytest.fail("Invalid credentials opened a worker")
    assert "secret" not in str(error.value)


@pytest.mark.asyncio
async def test_delivery_is_validated_before_request(send):
    async with stock() as bridge:
        for task in (
            TaskEnvelope(task_id="t", payload={"sku": 3}),
            TaskEnvelope(task_id="t", payload={"sku": "42", "headers": {}}),
            TaskEnvelope(task_id="t", payload={"sku": "42"}, service="another"),
        ):
            assert await invoke(bridge, task=task, retries=1) == [
                {"status": "failed", "meta": {"bridge": {"code": "invalid_input"}}}
            ]
        oversized_query = TaskEnvelope(task_id="t", payload={"sku": "x" * 70000})
        assert (await invoke(bridge, task=oversized_query))[-1]["meta"]["bridge"]["code"] == "invalid_input"
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("response", "field", "code"),
    [
        (httpx.Response(302, headers={"Location": "https://other.invalid"}), None, "upstream_rejected"),
        (httpx.Response(403, text="private-body"), None, "upstream_rejected"),
        (httpx.Response(202, text="pending"), None, "upstream_rejected"),
        (httpx.Response(206, text="partial"), None, "upstream_rejected"),
        (httpx.Response(200, text="abc", headers={"content-type": "text/html"}), None, "invalid_response"),
        (httpx.Response(200, text=""), None, "invalid_response"),
        (httpx.Response(200, content=b"\xff", headers={"content-type": "text/plain"}), None, "invalid_response"),
        (
            httpx.Response(200, headers={"content-encoding": "br", "content-type": "text/plain"}),
            None,
            "invalid_response",
        ),
        (httpx.Response(200, json={"private-body": "secret"}), "value", "invalid_response"),
        (httpx.Response(200, json={"value": 32}), "value", "invalid_response"),
        (httpx.Response(200, json=[]), "value", "invalid_response"),
        (httpx.Response(200, content=b"{", headers={"content-type": "application/json"}), "value", "invalid_response"),
        (
            httpx.Response(200, content=b'{"value":"\\udfff"}', headers={"content-type": "application/json"}),
            "value",
            "invalid_response",
        ),
    ],
)
async def test_permanent_failure_skips_retries(response, field, code, send):
    send.return_value = response
    async with stock(result_field=field) as bridge:
        events = await invoke(bridge, retries=3)
    assert events[-1] == {"status": "failed", "meta": {"bridge": {"code": code}}}
    assert send.await_count == 1 and response.is_closed


class Stream(httpx.AsyncByteStream):
    def __init__(self, wait=False):
        self.closed = False
        self.wait = wait
        self.started = asyncio.Event()

    async def __aiter__(self):
        yield b"ab"
        self.started.set()
        if self.wait:
            await asyncio.Future()
        yield b"cd"

    async def aclose(self):
        self.closed = True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limit", "wait", "expected"), [(4, False, "completed"), (3, False, "response_too_large"), (4, True, "timeout")]
)
async def test_stream_limit_deadline_and_cleanup(send, limit, wait, expected):
    stream = Stream(wait)
    send.return_value = httpx.Response(200, stream=stream, headers={"content-type": "text/plain"})
    async with stock(max_response_bytes=limit, timeout_seconds=0.05 if wait else 10) as bridge:
        result = (await invoke(bridge))[-1]
    assert stream.closed
    if expected == "completed":
        assert result == {"status": "completed", "result": {"text": "abcd"}}
    else:
        assert result == {"status": "failed", "meta": {"bridge": {"code": expected}}}


@pytest.mark.asyncio
async def test_cancel_closes_response_without_publishing_success(send):
    stream = Stream(True)
    send.return_value = httpx.Response(200, stream=stream, headers={"content-type": "text/plain"})
    async with asyncio.timeout(5), stock(cancellation=True) as bridge:
        publish = AsyncMock()
        task = asyncio.create_task(
            bridge.handle(TaskEnvelope(task_id="t", payload={"sku": "1"}), SimpleNamespace(publish_status=publish))
        )
        await stream.started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        assert stream.closed
        publish.assert_awaited_once_with(status="running", meta={"bridge": {"phase": "requesting"}})


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("failure", "code"),
    [
        (httpx.ConnectTimeout("private-url"), "timeout"),
        (httpx.ReadError("private-url"), "upstream_unavailable"),
        (httpx.Response(429, text="private-body"), "upstream_unavailable"),
    ],
)
async def test_transient_failure_uses_only_worker_budget(send, failure, code, caplog):
    send.side_effect = [failure, failure]
    async with stock() as bridge:
        with pytest.raises(Exception, match=f"^{code}$") as error:
            await invoke(bridge, retries=1)
        assert error.value.__context__ is None
        events = await invoke(bridge, retries=1, attempt=1)
    assert send.await_count == 2
    assert events[-1] == {"status": "failed", "meta": {"bridge": {"code": code}}}
    assert "private-" not in caplog.text + str(events)


async def process(service, handler):
    while not await service.run_once(handler):
        await asyncio.sleep(0.02)


@pytest.mark.asyncio
async def test_live_retry_and_permanent_failure(live, send):
    send.side_effect = [
        httpx.Response(503, text="private-body"),
        httpx.Response(200, text="available"),
        httpx.Response(400, text="private-body"),
    ]
    bridge = stock(name=live, backend=None, retry_policy=RetryPolicy(max_retries=1, delay_ms=10))
    service = bridge.service
    async with asyncio.timeout(15), service, bridge:
        await service.submit("retry", {"sku": "1"})
        await process(service, bridge.handle)
        assert (await service.latest("retry")).event["status"] == "running"
        await process(service, bridge.handle)
        assert (await service.latest("retry")).event["result"] == {"text": "available"}
        await service.submit("rejected", {"sku": "2"})
        await process(service, bridge.handle)
        failure = (await service.latest("rejected")).event
        assert failure["status"] == "failed"
        assert failure["meta"]["bridge"] == {"code": "upstream_rejected"}
        assert "private-body" not in str(failure)
        assert send.await_count == 3


@pytest.mark.asyncio
async def test_live_renewal_and_interruption_before_commit(live, reports):
    bridge = stock(
        name=live,
        backend=None,
        method="POST",
        url=reports.url,
        result_field="summary",
        lease_ms=1500,
        retry_policy=RetryPolicy(max_retries=2, delay_ms=5),
    )
    service = bridge.service
    returned = asyncio.Event()

    async def interrupted(task, context):
        await bridge.handle(task, context)
        returned.set()
        await asyncio.Future()

    async with asyncio.timeout(20), service, bridge:
        await service.submit("repeat", {"sku": "1"})
        async with asyncio.TaskGroup() as group:
            first = group.create_task(process(service, interrupted))
            await reports.started.wait()
            await asyncio.sleep(1.8)  # The blocked request spans at least one lease.
            reports.release.set()
            await returned.wait()
            first.cancel()
        assert (await service.latest("repeat")).event["status"] == "running"
        await process(service, bridge.handle)
        assert (await service.latest("repeat")).event["result"] == {"text": "November report"}
        assert reports.requests == [{"sku": "1"}, {"sku": "1"}]


@pytest.mark.asyncio
async def test_example_authorization_and_cancellation(live, reports, monkeypatch):
    import runpy
    from pathlib import Path

    create_app = runpy.run_path(str(Path(__file__).resolve().parents[2] / "examples/bridge_http.py"))["create_app"]
    monkeypatch.setenv("BRIDGE_NAME", live)
    monkeypatch.setenv("REPORT_URL", reports.url)
    monkeypatch.setenv("BRIDGE_ACCESS_TOKEN", "test-access")
    app = create_app()
    async with (
        asyncio.timeout(15),
        app.router.lifespan_context(app),
        httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
    ):
        task = {"task_id": "t", "payload": {"month": "2026-11"}}
        assert (await client.post("/tasks", json=task)).status_code == 403
        client.headers["Authorization"] = "Bearer test-access"
        assert (await client.post("/tasks", json=task)).status_code == 202
        await reports.started.wait()
        assert (await client.post("/tasks/t/cancel")).status_code == 202
        history = await client.get("/events/t")
        assert '"cancelled"' in history.text
        assert (await client.get("/status/t")).json()["event"]["status"] == "cancelled"
        reports.release.set()
