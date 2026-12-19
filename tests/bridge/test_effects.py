"""A Bridge write must never gain permission from a retry or an ambiguous response."""

import asyncio
import json
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI
from redis.asyncio import Redis

from relayna.bridge import EffectBridge, RedisCheckpointStore
from relayna.consumer import RetryPolicy

DESCRIPTOR = {
    "version": "1.0",
    "title": "Change order",
    "input_schema": {"type": "object", "properties": {"order": {"type": "string"}}, "required": ["order"]},
    "actions": [],
}
ARGS = {"order": "A123"}
TASK = {"task_id": "t", "payload": ARGS}


async def allow(task_id, arguments):
    return task_id == "t" and arguments == ARGS


async def reviewer(request, task_id, command):
    return request.headers.get("x-test-reviewer") == "allowed" and task_id == "t"


def effect(name, store, send, *, gated=True, **changes):
    settings = {
        "name": name,
        "descriptor": DESCRIPTOR,
        "deployment": "test",
        "operation_version": "v1",
        "side_effects": "external",
        "checkpoints": store,
        "dispatch": send,
        "authorize": allow,
        "approval_prompt": "Apply this order change?" if gated else None,
        "authorize_interaction": reviewer if gated else None,
        "approval_check_ms": 75,
        "lease_ms": 650,
        "retry_policy": RetryPolicy(max_retries=2, delay_ms=10),
    }
    return EffectBridge(**(settings | changes))


def http(bridge):
    app = FastAPI()
    app.include_router(bridge.service.router())
    return httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test")


async def process(bridge):
    while not await bridge.service.run_once(bridge.handle):
        await asyncio.sleep(0.02)


async def ask(bridge, client):
    assert (await client.post("/tasks", json=TASK)).status_code == 202
    await process(bridge)
    latest = (await bridge.service.latest("t")).event
    assert latest["status"] == "waiting_for_approval" and "result" not in latest
    meta = latest["meta"]["interaction"]
    return {
        "action": "approve",
        "interaction_id": "reply",
        "expected_revision": meta["revision"],
        "question_id": meta["question"]["id"],
        "input": {"approved": True},
    }


@pytest.mark.asyncio
@pytest.mark.parametrize("approved", [True, False])
async def test_approval_replay_and_denial(live, checkpoint_url, approved):
    send = AsyncMock(return_value="updated")
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        bridge = effect(live, RedisCheckpointStore(db), send)
        async with bridge.service, bridge, http(bridge) as client:
            profile = (await client.get("/relayna/capabilities")).json()["service_profile"]
            assert profile["side_effects"] == "external" and profile["mode"] == "interactive"
            command = await ask(bridge, client)
            command["input"]["approved"] = approved
            send.assert_not_awaited()
            path = "/tasks/t/interactions"
            assert (await client.post(path, json=command)).status_code == 403
            client.headers["x-test-reviewer"] = "allowed"
            receipt = await client.post(path, json=command)
            assert receipt.status_code == 202
            assert (await client.post(path, json=command)).json() == receipt.json()
            await process(bridge)
            terminal = (await bridge.service.latest("t")).event
            events = (await client.get("/history/t")).json()["events"]
            assert events[-1] == (await client.get("/status/t")).json()["event"] == terminal
            waiting, feedback, *after = events
            assert waiting["meta"]["interaction"]["revision"] == 0
            assert feedback["meta"]["interaction"]["revision"] == 1
            assert [event["status"] for event in after] == (["running", "completed"] if approved else ["failed"])
            assert all(event["meta"]["interaction"] == {"revision": 1} for event in after)
            replay = await client.get("/events/t", headers={"Last-Event-ID": feedback["event_id"]})
            data = [json.loads(line[6:]) for line in replay.text.splitlines() if line.startswith("data: ")]
            assert [event for event in data if "event_id" in event] == after
            if approved:
                assert after[0]["meta"]["bridge"] == {"phase": "dispatching"}
                assert terminal["status"] == "completed" and terminal["result"] == {"text": "updated"}
                assert send.await_count == 1
            else:
                assert terminal["status"] == "failed" and terminal["meta"]["bridge"]["code"] == "approval_denied"
                send.assert_not_awaited()
            assert (await client.post(path, json=command | {"interaction_id": "late"})).status_code == 409


async def reply(client, command, **changes):
    response = await client.post(
        "/tasks/t/interactions", headers={"x-test-reviewer": "allowed"}, json=command | changes
    )
    assert response.status_code == 202, response.text


@pytest.mark.asyncio
async def test_invalid_replies_never_authorize(live, checkpoint_url):
    send = AsyncMock(return_value="unexpected")
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        bridge = effect(live, RedisCheckpointStore(db), send)
        async with bridge.service, bridge, http(bridge) as client:
            cmd = await ask(bridge, client)
            missing_id = {k: v for k, v in cmd.items() if k != "question_id"}
            invalid = cmd | {"input": {"approved": "yes"}}
            for malformed in [missing_id, invalid]:
                response = await client.post(
                    "/tasks/t/interactions", headers={"x-test-reviewer": "allowed"}, json=malformed
                )
                assert response.status_code == 422
            await reply(client, cmd, interaction_id="wrong-question", question_id="other")
            await reply(client, cmd, interaction_id="stale", expected_revision=1)
            await reply(
                client, {k: v for k, v in cmd.items() if k != "expected_revision"}, interaction_id="no-revision"
            )
            await process(bridge)
            send.assert_not_awaited()
            history = await bridge.service._client().history(f"{live}.status", "t")
            assert [
                event.event["meta"]["interaction"]["reason"] for event in history if event.event["status"] == "feedback"
            ] == ["question_mismatch", "stale_revision", "revision_required"]
            await reply(client, cmd)
            await reply(client, cmd, interaction_id="also-allowed")
            await reply(client, cmd, interaction_id="veto", input={"approved": False})
            await reply(client, cmd, interaction_id="override")
            await process(bridge)
            event = (await bridge.service.latest("t")).event
            assert event["status"] == "failed" and event["meta"]["bridge"]["code"] == "approval_denied"
            send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["decision", "cancel_after_decision", "accepted", "completed", "deduplicated"])
async def test_worker_lost_after_approval(live, checkpoint_url, stop):
    keys = []

    async def change(args, key):
        assert args == ARGS
        keys.append(key)
        return "changed"

    async with asyncio.timeout(18), Redis.from_url(checkpoint_url) as db:
        options = {"idempotent": stop == "deduplicated"}
        store = RedisCheckpointStore(db)
        persist = store.compare_and_set
        paused = asyncio.Event()

        async def interrupt(key, expected, value):
            raw = json.loads(value)
            before = stop in ("accepted", "deduplicated") and raw["state"] == "completed"
            if not before:
                assert await persist(key, expected, value)
            decided = stop in ("decision", "cancel_after_decision") and raw["decision"] and raw["state"] == "pending"
            if before or decided or stop == raw["state"]:
                paused.set()
                await asyncio.Future()
            return True

        store.compare_and_set = interrupt
        first = effect(live, store, change, **options)
        async with first.service, first, http(first) as client, asyncio.TaskGroup() as group:
            command = await ask(first, client)
            await reply(client, command)
            await reply(client, command, interaction_id="again")
            worker = group.create_task(first.service.run_forever(first.handle))
            await paused.wait()
            worker.cancel()
        raw = json.loads(await db.get(f"relayna:bridge:test:{live}:t"))
        assert raw["decision"] and raw["decision_id"] == "reply" and raw["question_id"] == command["question_id"]
        second = effect(live, RedisCheckpointStore(db), change, **options)
        async with second.service, second, http(second) as client:
            if stop == "cancel_after_decision":
                assert (await client.post("/tasks/t/cancel")).status_code == 202
            await process(second)
            terminal = (await second.service.latest("t")).event
            history = [row.event for row in await second.service._client().history(f"{live}.status", "t")]
        assert terminal["meta"]["interaction"] == {"revision": 1}
        assert all(event["meta"]["interaction"]["revision"] == 1 for event in history[1:])
        if stop == "cancel_after_decision":
            assert [event["status"] for event in history] == ["waiting_for_approval", "cancelled"]
            assert not keys
            return
        if stop == "accepted":
            assert terminal["status"] == "failed" and terminal["meta"]["bridge"]["code"] == "outcome_unknown"
        else:
            assert terminal["status"] == "completed" and terminal["result"] == {"text": "changed"}
        assert keys == [raw["request_key"]] * (2 if stop == "deduplicated" else 1)
        assert keys[0] not in json.dumps(history) and ARGS["order"] not in json.dumps(history)


@pytest.mark.asyncio
@pytest.mark.parametrize("idempotent", [False, True])
async def test_timeout_after_acceptance(live, checkpoint_url, idempotent):
    accepted = {}
    keys = []

    async def change(args, key):
        keys.append(key)
        if key not in accepted:
            accepted[key] = args
            await asyncio.Future()
        return "changed"

    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        bridge = effect(live, RedisCheckpointStore(db), change, timeout_seconds=0.05, idempotent=idempotent)
        async with bridge.service, bridge, http(bridge) as client:
            await reply(client, await ask(bridge, client))
            await process(bridge)
            if idempotent:
                await process(bridge)
            event = (await bridge.service.latest("t")).event
            assert len(accepted) == 1
            assert event["meta"]["interaction"] == {"revision": 1}
            if idempotent:
                assert event["status"] == "completed" and keys == list(accepted) * 2
            else:
                assert event["status"] == "failed" and event["meta"]["bridge"]["code"] == "outcome_unknown"
                assert keys == list(accepted)


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["queued", "before_review", "waiting", "authorizing", "reserved"])
async def test_cancel_race(live, checkpoint_url, when):
    started = asyncio.Event()
    release = asyncio.Event()

    async def authorize(task_id, args):
        if when == "authorizing":
            started.set()
            await release.wait()
        return True

    async def change(args, key):
        started.set()
        await release.wait()
        return "changed"

    send = AsyncMock(side_effect=change)
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        bridge = effect(live, RedisCheckpointStore(db), send, authorize=authorize, gated=when != "queued")
        async with bridge.service, bridge, http(bridge) as client, asyncio.TaskGroup() as group:
            assert (await client.post("/tasks/missing/cancel")).status_code == 404
            if when in ("queued", "before_review"):
                await bridge.service.submit("t", ARGS)
            else:
                cmd = await ask(bridge, client)
                if when != "waiting":
                    await reply(client, cmd)
                    worker = group.create_task(process(bridge))
                    await started.wait()
            response = await client.post("/tasks/t/cancel")
            release.set()
            assert response.status_code == (409 if when == "reserved" else 202), response.text
            if when in ("queued", "before_review", "waiting"):
                await process(bridge)
            else:
                await worker
            event = (await bridge.service.latest("t")).event
            if when == "queued":
                assert "interaction" not in event["meta"]
            else:
                revision = 0 if when in ("before_review", "waiting") else 1
                assert event["meta"]["interaction"] == {"revision": revision}
            if when == "reserved":
                assert event["status"] == "completed"
                send.assert_awaited_once()
            else:
                send.assert_not_awaited()
                assert event["status"] == "cancelled", event


@pytest.mark.asyncio
async def test_veto_arriving_immediately_before_seal(live, checkpoint_url):
    send = AsyncMock(return_value="unexpected")

    async def authorize(task_id, args):
        await reply(client, cmd, interaction_id="last-minute", input={"approved": False})
        return True

    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        bridge = effect(live, RedisCheckpointStore(db), send, authorize=authorize)
        async with bridge.service, bridge, http(bridge) as client:
            cmd = await ask(bridge, client)
            await reply(client, cmd)
            await process(bridge)
            await process(bridge)
            assert (await bridge.service.latest("t")).event["meta"]["bridge"]["code"] == "approval_denied"
            send.assert_not_awaited()


@pytest.mark.asyncio
async def test_effect_support_matches_client(live):
    from importlib.metadata import version

    from relayna.bridge import CheckpointStore

    send = AsyncMock()
    for gated in (False, True):
        worker = effect(live, AsyncMock(spec=CheckpointStore), send, gated=gated)
        async with worker.service:
            await worker.service.ping()
            if gated and worker.service.profile.backend == "spooltail" and version("relayna-spooltail") == "0.0.8":
                with pytest.raises(RuntimeError, match="DEFER"):
                    await worker.__aenter__()
            else:
                async with worker:
                    assert worker.service.profile.mode == ("interactive" if gated else "standard")
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["read", "pending", "reserved", "completed"])
async def test_checkpoint_outage(live, checkpoint_url, stage):
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        store = RedisCheckpointStore(db)
        persist = store.compare_and_set

        async def outage(key, expected, value):
            if json.loads(value)["state"] == stage:
                raise ConnectionError("secret details")
            return await persist(key, expected, value)

        send = AsyncMock(return_value="changed")
        if stage == "read":
            store.read = AsyncMock(side_effect=ConnectionError("secret details"))
        store.compare_and_set = outage
        bridge = effect(live, store, send, gated=False, retry_policy=None)
        async with bridge.service, bridge, http(bridge) as client:
            await bridge.service.submit("t", ARGS)
            if stage == "read":
                response = await client.post("/tasks/t/cancel")
                assert response.status_code == 503 and "secret" not in response.text
            await process(bridge)
            latest = (await bridge.service.latest("t")).event
            assert latest["status"] == "failed" and "secret" not in json.dumps(latest)
            assert "interaction" not in latest["meta"]
            if stage == "completed":
                assert latest["meta"]["bridge"]["code"] == "outcome_unknown"
                send.assert_awaited_once()
            else:
                assert latest["meta"]["bridge"]["code"] == "checkpoint_unavailable"
                send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("reviewed", [False, True])
async def test_checkpoint_unavailable_keeps_last_public_revision(live, checkpoint_url, reviewed):
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        store = RedisCheckpointStore(db)
        send = AsyncMock(side_effect=TimeoutError)
        retry = RetryPolicy(max_retries=1, delay_ms=10) if reviewed else None
        bridge = effect(live, store, send, idempotent=True, retry_policy=retry)
        async with bridge.service, bridge, http(bridge) as client:
            if reviewed:
                await reply(client, await ask(bridge, client))
                await process(bridge)
                assert (await bridge.service.latest("t")).event["status"] == "running"
            else:
                await bridge.service.submit("t", ARGS)
            store.read = AsyncMock(side_effect=ConnectionError("private"))
            await process(bridge)
            terminal = (await bridge.service.latest("t")).event
            assert terminal["status"] == "failed"
            assert terminal["meta"]["bridge"] == {"code": "checkpoint_unavailable"}
            assert terminal["meta"]["interaction"] == {"revision": int(reviewed)}
            assert send.await_count == int(reviewed)


@pytest.mark.asyncio
async def test_cancel_wins_between_seal_and_reservation(live, checkpoint_url):
    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        store = RedisCheckpointStore(db)
        persist = store.compare_and_set
        responses = []

        async def cancel(key, expected, value):
            if json.loads(value)["state"] == "reserved":
                assert json.loads(value)["seal"]
                for _ in range(2):
                    responses.append((await client.post("/tasks/t/cancel")).status_code)
            return await persist(key, expected, value)

        send = AsyncMock(return_value="unexpected")
        store.compare_and_set = cancel
        bridge = effect(live, store, send, retry_policy=None)
        async with bridge.service, bridge, http(bridge) as client:
            await reply(client, await ask(bridge, client))
            await process(bridge)
            assert responses == [202, 202]
            event = (await bridge.service.latest("t")).event
            assert event["status"] == "cancelled"
            assert event["meta"]["interaction"] == {"revision": 1}
            send.assert_not_awaited()


@pytest.fixture
def local(monkeypatch):
    from relayna.bridge import CheckpointStore

    monkeypatch.delenv("RELAYNA_REDIS_URL_FILE", raising=False)
    monkeypatch.delenv("RELAYNA_AMQP_URL_FILE", raising=False)
    monkeypatch.setenv("RELAYNA_REDIS_URL", "redis://localhost:6379")
    monkeypatch.setenv("RELAYNA_AMQP_URL", "amqp://localhost:5672/")
    store = AsyncMock(spec=CheckpointStore)
    store.read.return_value = None

    async def persist(key, expected, value):
        if store.read.return_value != expected:
            return False
        store.read.return_value = value
        return True

    store.compare_and_set.side_effect = persist
    send = AsyncMock(return_value="updated")

    def build(**changes):
        return effect("orders", store, send, backend="rabbitmq_redis", **({"gated": False} | changes))

    return build, store, send


def delivery(**changes):
    from types import SimpleNamespace

    defaults = {
        "redelivered": False,
        "max_retries": 0,
        "retry_attempt": 0,
        "publish_status": AsyncMock(),
        "publish_interaction": AsyncMock(),
        "feedback_history": AsyncMock(return_value=[]),
        "defer": AsyncMock(),
        "seal_feedback": AsyncMock(return_value="seal"),
    }
    return SimpleNamespace(**(defaults | changes))


async def invoke(worker, *, task=TASK, **settings):
    from relayna.contracts import TaskEnvelope

    ctx = delivery(**settings)
    async with worker:
        await worker.handle(TaskEnvelope(**task), ctx)
    if ctx.defer.await_count:
        return "deferred"
    result = ctx.publish_status.await_args.kwargs
    if result["status"] == "failed":
        return result["meta"]["bridge"]["code"]
    return result["status"]


@pytest.mark.parametrize(
    "options",
    [
        {"side_effects": "read_only"},
        {"idempotent": 1},
        {"approval_prompt": ""},
        {"authorize": None},
        {"dispatch": None},
        {"gated": True, "authorize_interaction": None},
        {"authorize_interaction": reviewer},
        {"deadline_seconds": False},
        {"approval_check_ms": -1},
        {"max_result_bytes": 131073},
        {"deployment": ""},
        {"operation_version": "a:b"},
        {
            "descriptor": DESCRIPTOR
            | {
                "actions": [
                    {
                        "name": "approve",
                        "title": "Approve",
                        "input_schema": {
                            "type": "object",
                            "properties": {"approved": {"type": "boolean"}},
                            "required": ["approved"],
                        },
                    }
                ]
            }
        },
    ],
)
def test_configuration(local, options):
    with pytest.raises(ValueError):
        local[0](**options)


@pytest.mark.asyncio
async def test_worker_validation(local):
    from relayna.contracts import TaskEnvelope

    build, store, send = local
    worker = build()
    with pytest.raises(RuntimeError, match="Open"):
        await worker.handle(TaskEnvelope(**TASK), delivery())
    async with worker:
        with pytest.raises(RuntimeError, match="already"):
            await worker.__aenter__()
    assert await invoke(worker, task=TASK | {"service": "other"}) == "invalid_input"
    assert await invoke(worker, task=TASK | {"payload": ARGS | {"approved": True}}) == "invalid_input"
    assert await invoke(worker, redelivered=True) == "outcome_unknown"
    store.read.assert_awaited_once()
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", [False, 1, None, "true", PermissionError("private")])
async def test_only_explicit_permission_can_send(local, answer):
    build, _, send = local
    policy = AsyncMock(side_effect=[answer])
    assert await invoke(build(authorize=policy)) == "unauthorized"
    policy.assert_awaited_once_with("t", ARGS)
    assert await invoke(build()) == "unauthorized"
    send.assert_not_awaited()


@pytest.mark.asyncio
async def test_input_binding_and_durable_result(local):
    build, store, send = local

    async def authorize(task_id, args):
        args.clear()
        return True

    assert await invoke(build(authorize=authorize)) == "completed"
    record = json.loads(store.read.return_value)
    send.assert_awaited_once_with(ARGS, record["request_key"])
    assert await invoke(build()) == "completed"
    assert await invoke(build(), task=TASK | {"payload": {"order": "other"}}) == "checkpoint_mismatch"
    for patch in [{"gated": True}, {"operation_version": "new"}, {"idempotent": True}, {"max_result_bytes": 1}]:
        assert await invoke(build(**patch)) == "checkpoint_mismatch"
    for patch in [
        {"cursor": "feedback"},
        {"result": None},
        {"decision": True},
        {"version": "2"},
        {"request_key": "wrong"},
        {"decision_id": "id", "decision": True, "question_id": "a" * 32},
        {"question_id": "a" * 32, "announced": True},
    ]:
        store.read.return_value = json.dumps(record | patch)
        assert await invoke(build()) == "checkpoint_mismatch"
    send.assert_awaited_once()


@pytest.mark.asyncio
async def test_approval_bound_before_dispatch_and_recovery(local):
    build, store, send = local
    assert await invoke(build(gated=True)) == "deferred"
    waiting = json.loads(store.read.return_value)
    approved = waiting | {"decision": True, "cursor": "yes", "decision_id": "yes"}
    store.read.return_value = json.dumps(approved)
    assert await invoke(build(gated=True), task=TASK | {"payload": {"order": "other"}}) == "checkpoint_mismatch"
    assert await invoke(build(gated=True, approval_prompt="Changed")) == "checkpoint_mismatch"
    assert await invoke(build(gated=True, authorize=AsyncMock(return_value=False))) == "unauthorized"
    store.read.return_value = json.dumps(approved | {"state": "completed", "seal": "other", "result": "ok"})
    assert await invoke(build(gated=True)) == "checkpoint_mismatch"
    send.assert_not_awaited()


@pytest.mark.asyncio
async def test_retry_must_keep_approval_and_authorization(local):
    build, store, send = local
    assert await invoke(build(gated=True, idempotent=True)) == "deferred"
    reserved = json.loads(store.read.return_value) | {
        "state": "reserved",
        "cursor": "yes",
        "decision_id": "yes",
        "decision": True,
        "seal": "other",
    }
    store.read.return_value = json.dumps(reserved)
    assert await invoke(build(gated=True, idempotent=True)) == "checkpoint_mismatch"
    policy = AsyncMock(return_value=False)
    assert await invoke(build(gated=True, idempotent=True, authorize=policy)) == "outcome_unknown"
    policy.assert_awaited_once()
    send.assert_not_awaited()


@pytest.mark.asyncio
async def test_feedback_gap(local):
    from relayna._portable_types import CursorGapError

    build, _, send = local
    assert (
        await invoke(build(gated=True), feedback_history=AsyncMock(side_effect=CursorGapError(None))) == "feedback_gap"
    )
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("reply", [None, "", "é" * 4, "\ud800", ValueError("raw")])
async def test_unusable_response_is_ambiguous(local, reply):
    build, _, send = local
    send.side_effect = [reply]
    assert await invoke(build(max_result_bytes=7)) == "outcome_unknown"
    assert await invoke(build()) == "outcome_unknown"
    send.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["pending", "authorized", "reserved"])
async def test_deadline_checked_before_dispatch(local, stage, monkeypatch):
    import relayna.bridge._effects as effects

    now = [1000]
    monkeypatch.setattr(effects, "_now_ms", lambda: now[0])
    build, store, send = local
    persist = store.compare_and_set.side_effect

    async def slow_save(key, expected, value):
        result = await persist(key, expected, value)
        if json.loads(value)["state"] == stage:
            now[0] += 1000
        return result

    async def authorize(task_id, args):
        now[0] += 1000 if stage == "authorized" else 0
        return True

    store.compare_and_set.side_effect = slow_save
    code = await invoke(build(deadline_seconds=1, authorize=authorize))
    assert code == ("outcome_unknown" if stage == "reserved" else "expired")
    send.assert_not_awaited()


@pytest.mark.asyncio
async def test_checkpoint_conflict_respects_retry_budget(local):
    build, store, send = local
    from relayna.bridge._base import BridgeFailure

    store.compare_and_set.side_effect = None
    store.compare_and_set.return_value = False
    assert await invoke(build()) == "checkpoint_conflict"
    with pytest.raises(BridgeFailure, match="checkpoint_conflict"):
        await invoke(build(), max_retries=1)
    send.assert_not_awaited()


@pytest.mark.asyncio
@pytest.mark.parametrize("answer", ["y", "n"])
async def test_example(live, checkpoint_url, answer, monkeypatch, capsys):
    import runpy
    from pathlib import Path

    monkeypatch.setenv("BRIDGE_REDIS_URL", checkpoint_url)
    monkeypatch.setenv("BRIDGE_NAME", live)
    example = runpy.run_path(str(Path(__file__).resolve().parents[2] / "examples/bridge_effects.py"))
    monkeypatch.setattr("builtins.input", lambda prompt: answer)
    async with asyncio.timeout(15):
        await example["main"]()
    output = capsys.readouterr().out
    if answer == "y":
        assert example["changes"] == ["DEMO-42"] and "Shipment scheduled" in output
    else:
        assert not example["changes"] and "approval_denied" in output


@pytest.mark.asyncio
async def test_two_workers_racing_one_reservation(local):
    build, _, send = local
    # Both deliveries hold the very same pending checkpoint before the reservation.
    checking = asyncio.Barrier(2)

    async def authorized(task_id, args):
        await checking.wait()
        return True

    async with asyncio.timeout(5):
        outcomes = await asyncio.gather(*(invoke(build(authorize=authorized)) for _ in range(2)))
    assert sorted(outcomes) == ["checkpoint_conflict", "completed"]
    send.assert_awaited_once()


@pytest.mark.asyncio
async def test_recover_cancel_even_if_broker_notification_was_lost(local):
    from relayna._portable_types import SealedError

    build, store, send = local
    bridge = build(gated=True)
    assert await invoke(bridge) == "deferred"
    persist = store.compare_and_set.side_effect
    store.compare_and_set.side_effect = None
    store.compare_and_set.return_value = False
    with pytest.raises(SealedError):
        await bridge.service._cancel("t")
    store.compare_and_set.side_effect = persist
    await bridge.service.reserve_cancel("t")
    assert await invoke(build(gated=True), redelivered=True) == "cancelled"
    send.assert_not_awaited()
