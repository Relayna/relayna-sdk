"""Stream progress is public but never constitutes a completed task."""

import asyncio
import json
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI, Request, Response
from redis.asyncio import Redis

from relayna.bridge import RedisCheckpointStore, SSEBridge
from relayna.consumer import RetryPolicy

SPEC = {
    "version": "1.0",
    "title": "Live report",
    "input_schema": {"type": "object", "properties": {"q": {"type": "string"}}, "required": ["q"]},
    "actions": [],
}


def stream(name, url, store, **options):
    return SSEBridge(
        **(
            {
                "name": name,
                "url": url,
                "descriptor": SPEC,
                "deployment": "test",
                "operation_version": "1",
                "checkpoints": store,
                "side_effects": "read_only",
                "resume": True,
                "retry_policy": RetryPolicy(max_retries=1, delay_ms=10),
            }
            | options
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["resume", "no-resume", "gap", "repeat", "empty", "truncated"])
async def test_interrupted_stream(live, checkpoint_url, serve_app, mode):
    app = FastAPI()
    cursors = []

    @app.get("/feed")
    async def feed(request: Request):
        assert dict(request.query_params) == {"q": "test"}
        cursors.append(request.headers.get("last-event-id"))
        if mode == "empty":
            return Response("event: done\ndata:\n\n", media_type="text/event-stream")
        if len(cursors) == 1:
            body = ": initial\r\n\r\nid: 1\r\nevent: delta\r\ndata: first\r\n\r\ndata: skipped"
        else:
            cursor = {"gap": 3, "repeat": 1}.get(mode, 2)
            body = f"id: {cursor}\nevent: delta\ndata: next\ndata: line\n\n"
            if mode != "truncated":
                body += "event: done\ndata:\n\n"
        return Response(body, media_type="text/event-stream")

    async with asyncio.timeout(15), Redis.from_url(checkpoint_url) as redis, serve_app(app, "/feed") as url:
        worker = stream(live, url, RedisCheckpointStore(redis), resume=mode != "no-resume")
        async with worker.service as service, worker:
            await service.submit("s", {"q": "test"})
            while True:
                if not await service.run_once(worker.handle):
                    await asyncio.sleep(0.01)
                    continue
                event = (await service.latest("s")).event
                if event["status"] in ("completed", "failed"):
                    break
            history = [row.event for row in await service._client().history(f"{live}.status", "s")]
    assert cursors == ([None] if mode in ("empty", "no-resume") else [None, "1"])
    partial = [row["meta"]["bridge"]["delta"] for row in history if row["status"] == "running"]
    if mode == "resume":
        assert partial == ["first", "next\nline"]
        assert event["status"] == "completed" and event["result"] == {"text": "firstnext\nline"}
    else:
        assert event["status"] == "failed" and "result" not in event
        assert event["meta"]["bridge"]["code"] == {
            "empty": "invalid_response",
            "gap": "stream_gap",
            "repeat": "stream_gap",
        }.get(mode, "stream_interrupted")


@pytest.mark.asyncio
@pytest.mark.parametrize("pause", ["before-progress", "after-progress", "completed"])
async def test_stream_worker_loss(live, checkpoint_url, serve_app, pause):
    from fastapi.responses import StreamingResponse

    app = FastAPI()
    requests = []
    paused = asyncio.Event()

    @app.get("/feed")
    async def feed(request: Request):
        cursor = request.headers.get("last-event-id")
        requests.append(cursor)

        async def chunks():
            if not cursor:
                yield "id: 1\nevent: delta\ndata: A\n\n"
                if pause == "after-progress":
                    await asyncio.Future()
            yield "id: 2\nevent: delta\ndata: B\n\nevent: done\ndata:\n\n"

        return StreamingResponse(chunks(), media_type="text/event-stream")

    async with asyncio.timeout(18), Redis.from_url(checkpoint_url) as db, serve_app(app, "/feed") as url:
        store = RedisCheckpointStore(db)
        save = store.compare_and_set

        async def stop(key, old, value):
            assert await save(key, old, value)
            state = json.loads(value)
            if (pause == "before-progress" and state["sequence"] == 1) or (pause == "completed" and state["complete"]):
                paused.set()
                await asyncio.Future()
            return True

        store.compare_and_set = stop
        worker = stream(live, url, store, lease_ms=750)
        async with worker.service as service, worker, asyncio.TaskGroup() as group:
            await service.submit("s", {"q": "report"})
            active = group.create_task(service.run_forever(worker.handle))
            if pause == "after-progress":
                while not await service.latest("s"):
                    await asyncio.sleep(0.02)
            else:
                await paused.wait()
            active.cancel()
        replacement = stream(live, url, RedisCheckpointStore(db))
        async with replacement.service as service, replacement:
            while not await service.run_once(replacement.handle):
                await asyncio.sleep(0.02)
            history = [r.event for r in await service._client().history(f"{live}.status", "s")]
        assert [r["status"] for r in history] == ["running", "running", "completed"]
        assert [r["meta"]["bridge"]["delta"] for r in history[:2]] == ["A", "B"]
        assert history[-1]["result"] == {"text": "AB"}
        assert requests == ([None] if pause == "completed" else [None, "1"])


@pytest.fixture
def setup_stream():
    from relayna.bridge import CheckpointStore

    store = AsyncMock(spec=CheckpointStore)
    store.read.return_value = None

    async def save(key, expected, value):
        store.read.return_value = value
        return True

    store.compare_and_set.side_effect = save

    def build(**opts):
        return stream("test", "https://reports.invalid/stream", store, backend="spooltail", **opts)

    return build, store


@pytest.mark.parametrize(
    "options", [{"resume": 1}, {"max_events": 0}, {"max_events": 1025}, {"timeout_seconds": 0.0001}]
)
def test_stream_construction(setup_stream, options):
    with pytest.raises(ValueError):
        setup_stream[0](**options)


async def consume(bridge, body=b"", code=200, media="text/event-stream", repeat=False, payload=None):
    from types import SimpleNamespace

    import httpx

    from relayna.contracts import TaskEnvelope

    async def reply(request):
        if callable(body):
            await body()
        return httpx.Response(code, stream=httpx.ByteStream(body), headers={"Content-Type": media})

    ctx = SimpleNamespace(redelivered=repeat, max_retries=0, retry_attempt=0, publish_status=AsyncMock())
    async with bridge:
        bridge._transport.handle_async_request = reply
        await bridge.handle(TaskEnvelope(task_id="s", payload=payload or {"q": "x"}), ctx)
    terminal = ctx.publish_status.await_args.kwargs
    return terminal["meta"]["bridge"]["code"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("options", "args", "error"),
    [
        ({}, {"payload": {"bad": 1}}, "invalid_input"),
        ({}, {"repeat": True}, "checkpoint_missing"),
        ({}, {"code": 302}, "upstream_rejected"),
        ({}, {"media": "text/plain"}, "invalid_response"),
        ({}, {"body": b"data: \xff\n\n"}, "invalid_response"),
        ({"max_response_bytes": 8}, {"body": b":12345678"}, "response_too_large"),
        (
            {"max_events": 1},
            {"body": b"id: 1\nevent: delta\ndata: ok\n\nid: 2\nevent: delta\ndata: again\n\n"},
            "event_limit",
        ),
        ({}, {"body": b"event: delta\ndata: x\n\n"}, "stream_gap"),
        ({}, {"body": b"data: [DONE]\n\n"}, "invalid_response"),
    ],
)
async def test_stream_rejections(setup_stream, options, args, error):
    bridge = setup_stream[0](**options)
    with pytest.raises(RuntimeError):
        await bridge.handle(None, None)
    assert await consume(bridge, **args) == error


@pytest.mark.asyncio
async def test_stream_limits(setup_stream):
    import httpx

    build, store = setup_stream

    async def wait():
        await asyncio.Future()

    async def drop():
        raise httpx.ReadError("upstream detail")

    assert await consume(build(timeout_seconds=0.05), wait) == "timeout"
    assert await consume(build()) == "timeout"
    store.read.return_value = None
    assert await consume(build(resume=False), drop) == "stream_interrupted"
    assert await consume(build(resume=False), b"event: delta\ndata: A\n\n") == "stream_interrupted"
    assert await consume(build(resume=False), repeat=True) == "stream_interrupted"
    assert await consume(build(resume=True), repeat=True) == "checkpoint_mismatch"
    store.read.return_value = None
    assert await consume(build(), b"id: 1\nevent: delta\ndata: " + b"a" * 40 + b"\n\n") == "stream_interrupted"
    worker = build(max_response_bytes=72)
    worker.service.latest = AsyncMock(return_value=None)
    assert (
        await consume(worker, b"id: 2\nevent: delta\ndata: " + b"b" * 40 + b"\n\n", repeat=True) == "response_too_large"
    )
