"""Exercise the same application contract across service transports."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from relayna import FeedbackPendingError, RelaynaService
from relayna._portable_types import (
    CursorGapError,
    SealedError,
    StaleLeaseError,
    SubscriptionError,
    TransientError,
)
from relayna.consumer import RetryPolicy
from relayna.contracts import InteractionMeta

TEXT = {"type": "object", "properties": {"text": {"type": "string", "minLength": 1}}, "required": ["text"]}
APPROVE = {
    "name": "approve",
    "title": "Approve",
    "input_schema": {"type": "object", "properties": {"approved": {"type": "boolean"}}, "required": ["approved"]},
}
MESSAGE = {"name": "message", "title": "Message", "input_schema": TEXT}
CONVERSATION = {
    "version": "1.0",
    "natural_language": True,
    "strategy": "live",
    "streaming": True,
    "revisions": True,
    "side_effects": "read_only",
    "output": "text",
}
MODES = ("standard", "interactive", "conversational")


async def authorize(request, task_id, payload):
    return request.headers.get("x-test") == "allowed"


def options(mode: str) -> dict[str, Any]:
    actions = {"standard": [], "interactive": [APPROVE], "conversational": [MESSAGE]}[mode]
    return {
        "mode": mode,
        "descriptor": {
            "version": "1.0",
            "title": "Review",
            "description": "Return submitted text",
            "input_schema": TEXT,
            "actions": actions,
        },
        "side_effects": "read_only",
        "cancellation": True,
        "authorize_interaction": authorize if actions else None,
        "conversation": CONVERSATION if mode == "conversational" else None,
    }


def http(service):
    app = FastAPI()
    app.include_router(service.router())
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://test")


@pytest.mark.asyncio
@pytest.mark.parametrize("backend", ["spooltail", "rabbitmq_redis"])
@pytest.mark.parametrize("mode", MODES)
async def test_discovery(monkeypatch, backend, mode):
    monkeypatch.setenv("RELAYNA_AMQP_URL", "amqp://broker")
    monkeypatch.setenv("RELAYNA_REDIS_URL", "redis://storage")
    service = RelaynaService(name="review", backend=backend, **options(mode))
    async with http(service) as client:
        doc = (await client.get("/relayna/capabilities")).json()
        assert doc["topology_kind"] == backend
        assert doc["service_profile"] == {
            "version": "1.0",
            "backend": backend,
            "mode": mode,
            "title": "Review",
            "description": "Return submitted text",
            "input_schema": TEXT,
            "side_effects": "read_only",
            "output": "text",
            "cancellation": True,
        }
        flags = doc["feature_flags"]
        assert {"relayna.service.v1", "relayna.cancel.v1", "relayna.task_history.v1"} <= set(flags)
        assert ("interaction" in doc) == ("relayna.interactions.v1" in flags) == (mode != "standard")
        assert ("conversation" in doc) == ("relayna.conversation.v1" in flags) == (mode == "conversational")
        assert any(f.startswith("spooltail.") for f in flags) == (backend == "spooltail")
        paths = (await client.get("/openapi.json")).json()["paths"]
        assert ("/tasks/{task_id}/interactions" in paths) == (mode != "standard")
        assert ("/relayna/broker" in paths) == (backend == "spooltail")
        assert (await client.post("/tasks", json={"task_id": "t", "payload": {}})).status_code == 422


@pytest.fixture(params=["rabbitmq_redis", "spooltail"])
def live(request, monkeypatch):
    backend = request.param
    keys = ("AMQP_URL", "REDIS_URL") if backend == "rabbitmq_redis" else ("SPOOLTAIL_TARGET", "SPOOLTAIL_WS_URL")
    for key in keys:
        value = os.getenv(f"RELAYNA_TEST_{key}")
        if not value:
            pytest.skip(f"Set RELAYNA_TEST_{key} for disposable broker tests")
        name = key if backend == "spooltail" else f"RELAYNA_{key}"
        monkeypatch.delenv(f"{name}_FILE", raising=False)
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("RELAYNA_BACKEND", backend)
    return "qasdk" + uuid4().hex


async def process(service, handler):
    while not await service.run_once(handler):
        await asyncio.sleep(0.02)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", MODES)
async def test_live_service(live, mode):
    service = RelaynaService(name=live, **options(mode))
    task = {"task_id": "t", "payload": {"text": "hello", "parent_task_id": "source", "parent_revision": 2}}
    command = (
        {"action": "approve", "question_id": "q", "input": {"approved": True}}
        if mode == "interactive"
        else {"action": "message", "input": {"text": "new"}}
    )
    command.update(interaction_id="a", expected_revision=0)
    path = "/tasks/t/interactions"

    async def handle(task, context):
        state = InteractionMeta(
            revision=0, allowed_actions=[command["action"]], question={"id": "q", "prompt": "Approve?"}
        )
        if mode == "standard":
            await context.publish_status(status="running")
            with pytest.raises(RuntimeError):
                await context.feedback_history()
        else:
            if mode == "interactive":
                await context.publish_interaction(status="waiting_for_approval", state=state)
            else:
                await context.publish_partial(state=state, text="he", sequence=0)
            with pytest.raises(FeedbackPendingError):
                await context.seal_feedback()
            (update,) = await context.feedback_history()
            validated = context.validate_interaction(
                update, descriptor=service.descriptor, state=state, conversation=service.conversation
            )
            assert validated.model_dump() == command
            await context.publish_interaction_decision(update, disposition="applied", revision=1)
            await context.seal_feedback(after=update.feedback_id)
        await context.publish_status(status="completed", result={"text": task.payload["text"]})

    async with asyncio.timeout(12), service, http(service) as client:
        await service.ping()
        if service.profile.backend == "spooltail":
            assert (await client.get("/relayna/broker")).json()["broker"] == "spooltail"
        assert (await client.get("/status/t")).status_code == 404
        assert (await client.post("/tasks/t/cancel")).status_code == 404
        assert (await client.post("/tasks", json=task)).status_code == 202
        assert (await client.post("/tasks", json=task)).json() == {"task_id": "t"}
        assert (await client.post("/tasks", json=task | {"payload": {"text": "changed"}})).status_code == 409
        if mode == "standard":
            assert (await client.post(path, json=command)).status_code == 404
        else:
            assert (await client.post(path, json=command)).status_code == 403
            client.headers["x-test"] = "allowed"
            assert (await client.post(path, json=command | {"action": "unknown"})).status_code == 422
            first = await client.post(path, json=command)
            assert first.status_code == 202
            assert first.json()["status"] == "received"
            assert (await client.post(path, json=command)).json() == first.json()
            assert (await client.post(path, json=command | {"expected_revision": 1})).status_code == 409
        await process(service, handle)
        assert not await service.run_once(handle)
        terminal = (await client.get("/status/t")).json()["event"]
        assert terminal["status"] == "completed"
        assert terminal["result"] == {"text": "hello"}
        assert (await service.latest("t")).event == terminal
        assert (await client.post("/tasks/t/cancel")).status_code == 409
        if mode != "standard":
            assert (await client.post(path, json=command | {"interaction_id": "b"})).status_code == 409
        history = (await client.get("/history/t")).json()
        assert history["count"] == (2 if mode == "standard" else 3)
        assert history["events"][-1] == terminal
        cursor = history["events"][-2]["event_id"]
        assert (await client.get("/history/t", params={"after": cursor})).json()["events"] == [terminal]
        assert (await client.get("/history/t", params={"after": terminal["event_id"]})).json()["events"] == []
        assert (await client.get("/history/t?after=gone")).status_code == 410
        replay = await client.get("/events/t", headers={"Last-Event-ID": cursor})
        assert replay.text.count("event: status") == 1 and f"id: {terminal['event_id']}" in replay.text
        assert "event: gap" in (await client.get("/events/t", headers={"Last-Event-ID": "gone"})).text


@pytest.mark.asyncio
async def test_live_stop_redelivery_and_cancellation(live):
    service = RelaynaService(
        name=live,
        **options("standard"),
        retry_policy=RetryPolicy(max_retries=2, delay_ms=5),
        # Spooltail reclaims interrupted work on expiry. Rabbit releases it
        # immediately, so use the production lease to avoid timing out during I/O.
        lease_ms=1_500 if os.environ["RELAYNA_BACKEND"] == "spooltail" else 30_000,
        cancel_check_seconds=None,
    )
    started = asyncio.Event()
    attempts = []

    async def handle(task, context):
        attempts.append(task.task_id)
        if task.task_id == "repeat":
            if not context.redelivered:
                started.set()
                await asyncio.Future()
            await context.publish_status(status="completed", result={"text": "retried"})
        else:
            started.set()
            await asyncio.Future()

    async with asyncio.timeout(20), service, http(service) as client:
        assert await service.submit("repeat", {"text": "hello"}) == "repeat"
        first = asyncio.create_task(process(service, handle))
        await started.wait()
        first.cancel()
        with pytest.raises(asyncio.CancelledError):
            await first
        assert await service.latest("repeat") is None
        await process(service, handle)
        assert (await service.latest("repeat")).event["result"] == {"text": "retried"}
        started.clear()
        await service.submit("cancel", {"text": "bye"})
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(service.run_forever(handle))
            await started.wait()
            with pytest.raises(RuntimeError):
                await service.run_once(handle)
            assert (await client.post("/tasks/cancel/cancel", json={"mode": "hard"})).status_code == 422
            assert (await client.post("/tasks/cancel/cancel")).status_code == 202
            service.stop()
        assert (await service.latest("cancel")).event["status"] == "cancelled"
        assert attempts == ["repeat", "repeat", "cancel"]


@pytest.mark.parametrize(
    "mode,changes",
    [
        ("standard", {"backend": "missing"}),
        ("standard", {"mode": ""}),
        ("standard", {"name": "bad name"}),
        ("standard", {"authorize_interaction": authorize}),
        ("standard", {"cancellation": 1}),
        ("standard", {"conversation": CONVERSATION}),
        ("interactive", {"authorize_interaction": None}),
        ("interactive", {"descriptor": options("standard")["descriptor"]}),
        ("interactive", {"descriptor": options("conversational")["descriptor"]}),
        ("conversational", {"conversation": None}),
        ("conversational", {"side_effects": "external"}),
        ("conversational", {"output": "sources"}),
    ],
)
def test_invalid_settings(mode, changes):
    with pytest.raises(ValueError):
        RelaynaService(**({"name": "task", "backend": "spooltail"} | options(mode) | changes))


@pytest.mark.parametrize("name", ["parent_task_id", "parent_revision", "parent_service", "$reserved"])
def test_reserved_fields(name):
    spec = options("standard")["descriptor"]
    spec["input_schema"] = {"type": "object", "properties": {name: {"type": "string"}}}
    with pytest.raises(ValueError, match="reserved"):
        RelaynaService(name="task", descriptor=spec, backend="spooltail")


def test_env_selection(monkeypatch, tmp_path):
    monkeypatch.delenv("RELAYNA_BACKEND", raising=False)
    monkeypatch.delenv("RELAYNA_MODE", raising=False)
    monkeypatch.delenv("RELAYNA_AMQP_URL", raising=False)
    monkeypatch.delenv("RELAYNA_REDIS_URL", raising=False)
    path = tmp_path / "secret"
    monkeypatch.setenv("RELAYNA_AMQP_URL_FILE", str(path))
    monkeypatch.setenv("RELAYNA_REDIS_URL_FILE", str(tmp_path / "redis"))
    monkeypatch.setenv("SPOOLTAIL_TARGET", "invalid:port")
    spec = options("standard")["descriptor"]
    del spec["description"]

    def create():
        return RelaynaService(name="example", descriptor=spec)

    with pytest.raises(ValueError, match="AMQP"):
        create()
    path.write_text("amqp://broker\n")
    (tmp_path / "redis").write_text("redis://storage\n")
    service = create()
    assert service.profile.mode == "standard"
    assert service.profile.backend == "rabbitmq_redis"
    assert service.profile.description == service.profile.title
    monkeypatch.setenv("RELAYNA_AMQP_URL", "amqp://another")
    with pytest.raises(ValueError, match="AMQP"):
        create()
    monkeypatch.delenv("RELAYNA_AMQP_URL")
    for value in ("", "http://host", "amqp://host:123456", "amqp://host#fragment", "amqp://bad host"):
        path.write_text(value)
        with pytest.raises(ValueError, match="AMQP") as err:
            create()
        assert not value or value not in str(err.value)
    monkeypatch.setenv("RELAYNA_BACKEND", "spooltail")
    with pytest.raises(ValueError, match="TARGET"):
        create()
    monkeypatch.setenv("SPOOLTAIL_TARGET", "broker:7443")
    monkeypatch.setenv("SPOOLTAIL_WS_URL", "http://wrong")
    assert create().profile.backend == "spooltail"
    with pytest.raises(ValueError, match="WS_URL"):
        RelaynaService(name="example", **options("interactive"))
    monkeypatch.setenv("SPOOLTAIL_WS_URL", "wss://broker/ws")
    config = options("conversational")
    config["descriptor"]["actions"] = []
    config["conversation"] = CONVERSATION | {"natural_language": False}
    assert RelaynaService(name="search", **config).profile.mode == "conversational"


def test_rabbit_import_boundary():
    script = """
import sys
from relayna import RelaynaService
from relayna._rabbit import RabbitBackend
svc=RelaynaService(name='sample',backend='rabbitmq_redis',mode='standard',descriptor={
    'version':'1.0','title':'Sample','actions':[],'input_schema':{'type':'object'}})
svc.router()
assert not {'grpc','relayna_spooltail','websockets','relayna._spooltail'} & sys.modules.keys()
"""
    subprocess.run(
        [sys.executable, "-c", script],
        env={"RELAYNA_AMQP_URL": "amqp://broker", "RELAYNA_REDIS_URL": "redis://storage"},
        check=True,
        timeout=10,
    )


@pytest.mark.asyncio
async def test_errors_are_normalized_and_private(monkeypatch):
    service = RelaynaService(name="example", backend="spooltail", **options("standard") | {"cancellation": False})
    with pytest.raises(RuntimeError, match="Open"):
        await service.ping()
    backend = AsyncMock()
    service._backend = backend
    with pytest.raises(RuntimeError, match="already open"):
        await service.__aenter__()
    async with http(service) as client:
        assert (await client.post("/tasks/t/cancel")).status_code == 404
        assert "relayna.cancel.v1" not in (await client.get("/relayna/capabilities")).json()["feature_flags"]
        task = {"task_id": "t", "payload": {"text": "test"}}
        assert (await client.post("/tasks", json=task | {"service": "other"})).status_code == 422
        backend.latest.side_effect = TransientError("private")
        response = await client.get("/status/t")
        assert response.status_code == 503 and "private" not in response.text
        backend.history.side_effect = CursorGapError("first")
        assert (await client.get("/history/t")).json() == {"detail": {"earliest_event_id": "first"}}

        async def broken(*args, **kwargs):
            yield SimpleNamespace(kind="ready", data={})
            raise SubscriptionError("private")

        backend.subscribe = broken
        sse = await client.get("/events/t")
        assert "event: error" in sse.text and "private" not in sse.text


@pytest.mark.asyncio
async def test_interrupted_worker_releases_lease_and_handles_cancel_race():
    service = RelaynaService(name="example", backend="spooltail", **options("interactive"))
    backend = AsyncMock()
    service._backend = backend
    lease = SimpleNamespace(generation=1, record=SimpleNamespace(event={"task_id": "t", "payload": {"text": "test"}}))
    backend.claim.return_value = lease
    backend.latest.return_value = None

    async def handler(task, ctx):
        await ctx.seal_feedback()

    for failure in (StaleLeaseError(), TransientError()):
        backend.seal_feedback.side_effect = failure
        with pytest.raises(type(failure)):
            await service.run_once(handler)
        backend.abandon.assert_awaited_with(lease)
        backend.complete.assert_not_awaited()

    async def cancel(*args, **kwargs):
        backend.latest.return_value = SimpleNamespace(event={"event_id": "cancel"})
        raise SealedError

    backend.seal_feedback.side_effect = cancel
    assert await service.run_once(handler)
    assert backend.complete.await_args.args[2]["status"] == "cancelled"
    service.stop()
    await service.run_forever(handler)
    assert backend.abandon.await_count == 3


@pytest.mark.asyncio
async def test_live_deferral_and_retry(live):
    """A voluntary release preserves retry budget. Exhaustion commits one terminal failure."""
    if os.environ["RELAYNA_BACKEND"] == "spooltail":
        from relayna_spooltail import SettlementAction

        if not hasattr(SettlementAction, "DEFER"):
            pytest.skip("Deferral needs a compatible native client and broker")
    service = RelaynaService(name=live, **options("interactive"), retry_policy=RetryPolicy(max_retries=1, delay_ms=1))
    calls = []

    async def handle(task, ctx):
        calls.append((ctx.deferrals, ctx.retry_attempt))
        if ctx.deferrals == 0:
            await ctx.defer(delay_ms=5)
            return
        # Missing the required seal must never acknowledge a successful result.
        await ctx.publish_status(status="completed", result={"text": "unsealed"})

    async with asyncio.timeout(12), service, http(service) as client:
        await service.submit("task", {"text": "original"})
        for _ in range(3):
            await process(service, handle)
        assert calls == [(0, 0), (1, 0), (1, 1)]
        body = (await client.get("/history/task")).json()
        assert body["count"] == 1 and body["events"][0]["status"] == "failed"
        assert "unsealed" not in str(body)


@pytest.mark.asyncio
async def test_native_adapter_errors(monkeypatch):
    native = pytest.importorskip("relayna_spooltail")
    import grpc

    from relayna._portable_types import MissingTaskError
    from relayna._spooltail import SpooltailBackend
    from relayna.spooltail import SpooltailFeedbackError, SpooltailFeedbackSession

    client = AsyncMock()
    adapter = SpooltailBackend("service", client, "ws://broker/ws")
    for error, expected in (
        (native.StaleLeaseError(), StaleLeaseError),
        (native.SubscriptionError(), SubscriptionError),
        (grpc.aio.AioRpcError(grpc.StatusCode.INVALID_ARGUMENT, None, None), ValueError),
        (grpc.aio.AioRpcError(grpc.StatusCode.UNAVAILABLE, None, None), TransientError),
    ):
        client.ping.side_effect = error
        with pytest.raises(expected):
            await adapter.ping()

    for status, expected in ((404, MissingTaskError), (400, ValueError), (503, TransientError)):
        monkeypatch.setattr(
            SpooltailFeedbackSession, "__aenter__", AsyncMock(side_effect=SpooltailFeedbackError(status, "private"))
        )
        with pytest.raises(expected):
            await adapter.send_feedback("t", {}, feedback_id="a")


@pytest.mark.asyncio
async def test_documented_service_examples(live):
    from pathlib import Path

    guide = (Path(__file__).parents[1] / "docs/portable-services.md").read_text()
    namespace = {"__name__": "report"}
    for block in guide.split("```python\n")[1:]:
        code = block.split("\n```")[0]
        if "from report import" in code:
            continue
        exec(code, namespace)
    for name in ("review_service", "conversation_service"):
        assert namespace[name](authorize).profile.mode != "standard"
    namespace["service"].name = live
    await namespace["main"]()
