"""External job recovery across the two portable backends."""

import asyncio
import json
import os
from dataclasses import dataclass, field
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from relayna.bridge import JobBridge, JobPending, RedisCheckpointStore
from relayna.consumer import RetryPolicy

DESCRIPTOR = {
    "version": "1.0",
    "title": "Report job",
    "input_schema": {"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
    "actions": [],
}
PAYLOAD = {"month": "2026-11"}


@dataclass
class Reports:
    keys: list[str] = field(default_factory=list)
    jobs: dict[str, str] = field(default_factory=dict)
    polls: list[str] = field(default_factory=list)
    lookups: list[str] = field(default_factory=list)

    async def submit(self, args, key):
        assert args == PAYLOAD
        self.keys.append(key)
        return self.jobs.setdefault(key, "private-123")

    async def reconcile(self, key):
        self.lookups.append(key)
        return self.jobs.get(key)

    async def poll(self, job_id):
        self.polls.append(job_id)
        return JobPending(progress=42) if len(self.polls) == 1 else "report ready"


def report(name, remote, store, **changes):
    options = {
        "name": name,
        "descriptor": DESCRIPTOR,
        "deployment": "test",
        "operation_version": "2026-12",
        "submit": remote.submit,
        "poll": remote.poll,
        "idempotent_submit": True,
        "checkpoints": store,
        "side_effects": "read_only",
        "poll_interval_ms": 100,
        "lease_ms": 500,
        "timeout_seconds": 20,
        "retry_policy": RetryPolicy(max_retries=3, delay_ms=10),
    }
    return JobBridge(**(options | changes))


async def process(bridge):
    while not await bridge.service.run_once(bridge.handle):
        await asyncio.sleep(0.01)


@pytest.fixture
def checkpoint_url():
    url = os.getenv("RELAYNA_TEST_REDIS_URL")
    if not url:
        if os.getenv("RELAYNA_TEST_REQUIRE_LIVE") == "1":
            pytest.fail("Missing disposable checkpoint store")
        pytest.skip("Set RELAYNA_TEST_REDIS_URL for checkpoint recovery")
    return url


@pytest.mark.asyncio
async def test_resume_on_another_worker(live, checkpoint_url):
    remote = Reports()
    async with asyncio.timeout(16), Redis.from_url(checkpoint_url) as db:
        initial = report(live, remote, RedisCheckpointStore(db))
        async with initial.service, initial:
            await initial.service.submit("r", PAYLOAD)
            while not remote.keys:
                await process(initial)
            assert not remote.polls

        # Restore just this test's namespaced record before starting the new worker.
        key = f"relayna:bridge:test:{live}:r"
        backup = await db.dump(key)
        assert backup and await db.ttl(key) == -1
        assert await db.delete(key) == 1
        await db.restore(key, 0, backup)
        worker = report(live, remote, RedisCheckpointStore(db))
        async with worker.service, worker:
            await process(worker)
            await process(worker)
            latest = (await worker.service.latest("r")).event
            assert latest["result"] == {"text": "report ready"}
        assert remote.polls == ["private-123"] * 2 and len(remote.keys) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("stop", ["intent", "accepted", "lookup", "handle", "poll", "progress", "completed"])
async def test_worker_loss_between_steps(live, stop, checkpoint_url):
    remote = Reports()
    options = {"poll_interval_ms": 40}
    if stop == "lookup":
        options.update(reconcile=remote.reconcile, idempotent_submit=False)
    async with asyncio.timeout(18), Redis.from_url(checkpoint_url) as db:
        store = RedisCheckpointStore(db)
        save = store.compare_and_set
        paused = asyncio.Event()

        async def interrupt(key, previous, raw):
            r = json.loads(raw)
            before = stop in ("accepted", "lookup") and r["state"] == "polling"
            after = (
                r["state"] == stop
                or (stop == "handle" and r["job_id"] is not None)
                or (stop == "poll" and r["polls"] == 1)
                or (stop == "progress" and r["progress"] == 42)
            )
            if not before:
                assert await save(key, previous, raw)
            if before or after:
                paused.set()
                await asyncio.Future()
            return True

        store.compare_and_set = interrupt
        first = report(live, remote, store, **options)
        async with first.service, first, asyncio.TaskGroup() as group:
            await first.service.submit("r", PAYLOAD)
            worker = group.create_task(first.service.run_forever(first.handle))
            await paused.wait()
            worker.cancel()

        key = f"relayna:bridge:test:{live}:r"
        old = json.loads(await db.get(key))
        replacement = report(live, remote, RedisCheckpointStore(db), **options)
        async with replacement.service, replacement:
            while True:
                await process(replacement)
                latest = (await replacement.service.latest("r")).event
                if latest["status"] != "running":
                    break
            history = [item.event for item in await replacement.service._client().history(f"{live}.status", "r")]
        final = json.loads(await db.get(key))
        assert latest["status"] == final["state"] == "completed"
        assert latest["result"] == {"text": final["result"]} == {"text": "report ready"}
        assert final["deadline_ms"] == old["deadline_ms"]
        assert final["revision"] >= old["revision"]
        assert final["request_key"] == old["request_key"]
        assert final["polls"] == (3 if stop == "poll" else 2)
        assert remote.keys == [old["request_key"]] * (2 if stop == "accepted" else 1)
        assert remote.lookups == ([old["request_key"]] if stop == "lookup" else [])
        assert len(remote.jobs) == 1 and remote.polls == ["private-123"] * 2
        assert [event["status"] for event in history].count("completed") == 1
        assert "private-123" not in json.dumps(history) and final["request_key"] not in json.dumps(history)
        if stop == "completed":
            assert old == final


@pytest.mark.asyncio
async def test_defer_preserves_retry_budget_and_pending_cancellation(live, checkpoint_url):
    remote = Reports()
    attempts = []

    async def flaky_poll(job_id):
        if not remote.polls:
            remote.polls.append(job_id)
            raise ConnectionError("private-123")
        return await remote.poll(job_id)

    async with asyncio.timeout(12), Redis.from_url(checkpoint_url) as db:
        worker = report(
            live,
            remote,
            RedisCheckpointStore(db),
            poll=flaky_poll,
            retry_policy=RetryPolicy(max_retries=1, delay_ms=10),
            cancellation=True,
        )
        service = worker.service

        async def track(task, ctx):
            attempts.append((ctx.deferrals, ctx.retry_attempt))
            await worker.handle(task, ctx)

        async with service, worker:
            await service.submit("recover", PAYLOAD)
            while True:
                if not await service.run_once(track):
                    await asyncio.sleep(0.01)
                    continue
                latest = await service.latest("recover")
                if latest and latest.event["status"] != "running":
                    break
            assert latest.event["status"] == "completed"
            assert attempts[0] == (0, 0) and attempts[-1][1] == 1
            assert all(retry == 0 for _, retry in attempts[:2])
            assert len(remote.keys) == 1 and len(remote.polls) == 2
            await service.submit("cancelled", PAYLOAD)
            while len(remote.keys) < 2:
                await process(worker)
            await service._client().publish(f"{live}.cancel", {"task_id": "cancelled", "event_id": "cancel"})
            await process(worker)
            assert (await service.latest("cancelled")).event["status"] == "cancelled"
            assert len(remote.polls) == 2


class Memory:
    """Model exact-match writes for deterministic failure injection."""

    def __init__(self):
        self.raw = None

    async def read(self, key):
        return self.raw

    async def compare_and_set(self, key, expected, value):
        if self.raw != expected:
            return False
        self.raw = value
        return True

    def edit(self, **changes):
        self.raw = json.dumps(json.loads(self.raw) | changes)


@pytest.fixture
def clock(monkeypatch):
    import relayna.bridge._jobs as jobs

    now = [1000]
    monkeypatch.setattr(jobs, "_now_ms", lambda: now[0])
    return now


def local(remote, store, **options):
    return report("monthly", remote, store, backend="rabbitmq_redis", **options)


async def step(bridge, retries=0, deferrals=0, redelivered=False, **changes):
    from types import SimpleNamespace

    from relayna.contracts import TaskEnvelope

    ctx = SimpleNamespace(
        redelivered=redelivered,
        deferrals=deferrals,
        max_retries=retries,
        retry_attempt=0,
        publish_status=AsyncMock(),
        defer=AsyncMock(),
    )
    task = TaskEnvelope(**({"task_id": "r", "payload": PAYLOAD} | changes))
    async with bridge:
        await bridge.handle(task, ctx)
    if ctx.defer.await_count:
        ctx.defer.assert_awaited_once()
        return ctx.defer.await_args.kwargs
    return ctx.publish_status.await_args.kwargs


def failed(code):
    return {"status": "failed", "meta": {"bridge": {"code": code}}}


@pytest.fixture
def client(monkeypatch):
    monkeypatch.delenv("RELAYNA_REDIS_URL_FILE", raising=False)
    monkeypatch.delenv("RELAYNA_AMQP_URL_FILE", raising=False)
    monkeypatch.setenv("RELAYNA_REDIS_URL", "redis://localhost:6379")
    monkeypatch.setenv("RELAYNA_AMQP_URL", "amqp://localhost:5672/")
    import sys
    from types import SimpleNamespace

    stub = SimpleNamespace(SettlementAction=SimpleNamespace(DEFER=object()), Lease=SimpleNamespace(deferrals=0))
    monkeypatch.setitem(sys.modules, "relayna_spooltail", stub)
    return stub


@pytest.mark.parametrize(
    "option",
    [
        {"deployment": "a:b"},
        {"timeout_seconds": 0.0001},
        {"operation_version": ""},
        {"checkpoints": object()},
        {"poll": None},
        {"submit": None},
        {"idempotent_submit": False},
        {"idempotent_submit": 1},
        {"reconcile": 1},
        {"max_result_bytes": 131073},
        {"poll_interval_ms": 0},
        {"max_polls": True},
        {"side_effects": "external"},
    ],
)
def test_configuration(client, option):
    with pytest.raises(ValueError):
        local(Reports(), Memory(), **option)


@pytest.mark.asyncio
async def test_worker_checks(client):
    remote = Reports()
    bridge = report("monthly", remote, Memory(), backend="spooltail")
    async with bridge:
        with pytest.raises(RuntimeError, match="already open"):
            await bridge.__aenter__()
    with pytest.raises(RuntimeError, match="Open JobBridge"):
        await bridge.handle(None, None)
    assert await step(bridge, service="wrong") == failed("invalid_input")
    del client.Lease.deferrals
    with pytest.raises(RuntimeError, match="DEFER"):
        await step(bridge)
    assert not remote.keys
    with pytest.raises(ValueError):
        JobPending(progress=True)


@pytest.mark.asyncio
async def test_early_delivery_and_expiry(client, clock):
    remote, store = Reports(), Memory()
    worker = local(remote, store, timeout_seconds=0.25)
    assert await step(worker) == {"delay_ms": 100}
    clock[0] += 60
    assert await step(worker) == {"delay_ms": 40}
    assert not remote.polls
    clock[0] += 40
    assert await step(worker) == {"delay_ms": 100}
    assert json.loads(store.raw)["progress"] == 42
    clock[0] += 150
    assert await step(worker) == failed("timeout")
    assert await step(worker) == failed("timeout")
    assert len(remote.polls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reply", "expected"),
    [
        (None, "invalid_response"),
        ("", "invalid_response"),
        ("\ud800", "invalid_response"),
        ("💡💡", "response_too_large"),
        (JobPending(), "poll_limit"),
    ],
)
async def test_bad_result_and_poll_limit(client, clock, reply, expected):
    remote, store = Reports(), Memory()
    poll = AsyncMock(return_value=reply)
    worker = local(remote, store, poll=poll, max_polls=1, max_result_bytes=4)
    assert await step(worker) == {"delay_ms": 100}
    clock[0] += 100
    assert await step(worker) == failed(expected)
    assert await step(worker) == failed(expected)
    poll.assert_awaited_once_with("private-123")


@pytest.mark.asyncio
async def test_crash_after_reserving_last_poll(client, clock):
    remote, store = Reports(), Memory()
    worker = local(remote, store, poll=AsyncMock(side_effect=asyncio.CancelledError), max_polls=1)
    await step(worker)
    clock[0] += 100
    with pytest.raises(asyncio.CancelledError):
        await step(worker)
    assert await step(worker) == failed("poll_limit")


@pytest.mark.asyncio
async def test_failed_submission_requires_review(client):
    remote, store = Reports(), Memory()
    worker = local(remote, store, submit=AsyncMock(side_effect=ConnectionError("secret")))
    assert await step(worker) == failed("outcome_unknown")
    assert "secret" not in store.raw
    assert await step(worker) == failed("outcome_unknown")


@pytest.mark.asyncio
async def test_lost_submit_reply_cannot_be_resolved(client):
    from relayna.bridge._base import BridgeFailure

    remote, store = Reports(), Memory()
    submit = AsyncMock(side_effect=ConnectionError("secret"))
    worker = local(remote, store, submit=submit, reconcile=remote.reconcile, idempotent_submit=False)
    with pytest.raises(BridgeFailure, match="upstream_unavailable") as error:
        await step(worker, retries=1)
    assert error.value.__context__ is None
    assert await step(worker) == failed("outcome_unknown")
    assert remote.lookups == [submit.await_args.args[1]]
    submit.assert_awaited_once()


@pytest.mark.asyncio
async def test_total_deadline_interrupts_poll(client):
    remote, store = Reports(), Memory()
    stopped = asyncio.Event()

    async def block(job_id):
        try:
            await asyncio.Future()
        finally:
            stopped.set()

    worker = local(remote, store, poll=block, timeout_seconds=0.2, poll_interval_ms=1)
    await step(worker)
    await asyncio.sleep(0.01)
    async with asyncio.timeout(2):
        assert await step(worker) == failed("timeout")
    assert stopped.is_set()


@pytest.mark.asyncio
async def test_deadline_before_and_after_call(client, clock):
    remote, store = Reports(), Memory()

    async def overdue(args, key):
        clock[0] += 21_000
        return "private"

    worker = local(remote, store, submit=overdue)
    assert await step(worker) == failed("outcome_unknown")
    assert await step(local(remote, Memory()), deferrals=1) == failed("checkpoint_missing")
    assert not remote.keys


@pytest.mark.asyncio
async def test_store_outage_and_contention(client):
    remote = Reports()
    store = Memory()
    store.read = AsyncMock(side_effect=ConnectionError("sensitive"))
    assert await step(local(remote, store)) == failed("checkpoint_unavailable")
    for failure in (ConnectionError("secret"), False):
        store = Memory()
        store.compare_and_set = AsyncMock(side_effect=[failure])
        code = "checkpoint_conflict" if failure is False else "checkpoint_unavailable"
        assert await step(local(remote, store)) == failed(code)
    assert not remote.keys


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "changes",
    [
        {"version": "2"},
        {"operation_version": "other"},
        {"fingerprint": "wrong"},
        {"request_key": "wrong"},
        {"state": "completed"},
        {"job_id": None},
        {"state": "intent"},
        {"state": "completed", "result": "x" * 131073},
        {"state": "failed", "failure": "secret"},
        {"revision": 0},
    ],
    ids=[
        "version",
        "operation",
        "input",
        "key",
        "missing-result",
        "missing-id",
        "invalid-intent",
        "oversize",
        "unsafe-error",
        "revision",
    ],
)
async def test_invalid_records_block_io(client, changes):
    remote, store = Reports(), Memory()
    worker = local(remote, store)
    await step(worker)
    store.edit(**changes)
    assert await step(worker) == failed("checkpoint_mismatch")
    assert not remote.polls and len(remote.keys) == 1


@pytest.mark.asyncio
async def test_job_support_matches_client(live):
    from importlib.metadata import version

    remote = Reports()
    worker = report(live, remote, Memory())
    async with worker.service:
        await worker.service.ping()
        if worker.service.profile.backend == "spooltail" and version("relayna-spooltail") == "0.0.8":
            with pytest.raises(RuntimeError, match="DEFER"):
                async with worker:
                    pytest.fail("The pinned pair cannot defer")
        else:
            async with worker:
                assert worker.service.profile.side_effects == "read_only"
    assert not remote.keys


@pytest.mark.asyncio
async def test_redis_fences_stale_and_concurrent_updates(checkpoint_url):
    key = "relayna:bridge:test:race:" + uuid4().hex
    async with Redis.from_url(checkpoint_url) as first, Redis.from_url(checkpoint_url, decode_responses=True) as second:
        a, b = RedisCheckpointStore(first), RedisCheckpointStore(second)
        assert await a.read(key) is None
        assert await a.compare_and_set(key, None, "one")
        assert not await b.compare_and_set(key, None, "overwrite")
        assert await b.read(key) == "one"
        results = await asyncio.gather(a.compare_and_set(key, "one", "two"), b.compare_and_set(key, "one", "other"))
        assert sum(results) == 1
        assert not await a.compare_and_set(key, "one", "stale")
        assert await a.read(key) == ("two" if results[0] else "other")


@pytest.mark.asyncio
async def test_work_never_starts_after_slow_checkpoint(client, clock):
    class SlowSave(Memory):
        async def compare_and_set(self, *args):
            clock[0] += 21_000
            return await super().compare_and_set(*args)

    remote = Reports()
    assert await step(local(remote, SlowSave())) == failed("timeout")
    assert not remote.keys


@pytest.mark.asyncio
async def test_example_recovers_after_process_death(live, checkpoint_url, serve_app, monkeypatch, capsys):
    import runpy
    import sys
    from pathlib import Path

    path = Path(__file__).resolve().parents[2] / "examples/bridge_jobs.py"
    example = runpy.run_path(str(path))
    app = example["reports"]
    accepted, release = asyncio.Event(), asyncio.Event()
    submissions = []

    @app.middleware("http")
    async def lose_first_response(request, call_next):
        response = await call_next(request)
        if request.method == "POST":
            submissions.append(request.headers["Idempotency-Key"])
            if len(submissions) == 1:
                accepted.set()
                await release.wait()
        return response

    async with asyncio.timeout(25), serve_app(app) as url:
        monkeypatch.setenv("BRIDGE_NAME", live)
        monkeypatch.setenv("BRIDGE_REDIS_URL", checkpoint_url)
        monkeypatch.setenv("REPORT_SERVER", url)
        monkeypatch.setenv("REPORT_TASK_ID", "report")
        worker = await asyncio.create_subprocess_exec(
            sys.executable, "-I", str(path), stdout=asyncio.subprocess.DEVNULL
        )
        try:
            await accepted.wait()
        finally:
            if worker.returncode is None:
                worker.kill()
            await worker.wait()
            release.set()
        await example["main"]()
        assert "Report for 2026-11" in capsys.readouterr().out
        assert len(example["jobs"]) == 1 and submissions == list(example["jobs"]) * 2


@pytest.mark.asyncio
async def test_recovery_without_original_record_or_result_limit(client, clock):
    remote, store = Reports(), Memory()
    worker = local(remote, store, idempotent_submit=False, reconcile=remote.reconcile)
    assert await step(worker, redelivered=True) == failed("checkpoint_missing")
    assert not remote.keys
    await step(worker)
    clock[0] += 100
    await step(worker)
    clock[0] += 100
    assert (await step(worker))["result"] == {"text": "report ready"}
    assert await step(local(remote, store, max_result_bytes=2)) == failed("checkpoint_mismatch")
