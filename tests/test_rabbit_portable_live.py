"""Run only against disposable AMQP and Redis stores, using a unique service per test."""

import asyncio
import os
from uuid import uuid4

import pytest

from relayna._portable_types import (
    Action,
    ConflictError,
    CursorGapError,
    FeedbackPendingError,
    MissingTaskError,
    SealedError,
    StaleLeaseError,
    TransientError,
)
from relayna._rabbit import RabbitBackend

AMQP = os.getenv("RELAYNA_TEST_AMQP_URL")
REDIS = os.getenv("RELAYNA_TEST_REDIS_URL")
pytestmark = [
    pytest.mark.asyncio,
    pytest.mark.skipif(not AMQP or not REDIS, reason="Needs disposable RabbitMQ and Redis"),
]


def backend(name):
    return RabbitBackend(name, AMQP, REDIS)


def task(task_id="sample"):
    return {"task_id": task_id, "event_id": "task", "payload": {"text": "hello"}}


def status(event_id="done", state="completed"):
    return {"task_id": "sample", "event_id": event_id, "status": state}


async def claim(b, lease_ms=30000):
    async with asyncio.timeout(20):
        while not (lease := await b.claim(b.name + ".tasks", "workers", lease_ms=lease_ms, wait_ms=500)):
            pass
        return lease


async def test_parked_feedback_replay_and_seal():
    name = "qaparent" + uuid4().hex
    tasks, feedback, progress = (name + "." + kind for kind in ("tasks", "feedback", "status"))
    async with backend(name) as b:
        await b.ping()
        assert await b.claim(tasks, "workers", lease_ms=1000) is None
        assert await b.latest(progress, "sample") is None
        with pytest.raises(MissingTaskError):
            await b.send_feedback("sample", {}, feedback_id="early")
        assert await b.publish(tasks, task()) == await b.publish(tasks, task())
        with pytest.raises(ConflictError):
            await b.publish(tasks, task() | {"payload": {}})
        lease = await claim(b)
        await b.settle(lease, Action.RENEW, delay_ms=30000)
        assert lease.generation == 1
        await b.send_feedback("sample", {"answer": True}, feedback_id="first")
        await b.settle(lease, Action.DEFER, delay_ms=60000)
        second = await claim(b)
        assert (second.generation, second.deferrals) == (3, 1)
        with pytest.raises(StaleLeaseError):
            await b.publish(progress, status("p", "running"), lease=lease)
        await b.settle(second, Action.DEFER, delay_ms=60000)
        assert await b.claim(tasks, "workers", lease_ms=1000, wait_ms=50) is None
    async with backend(name) as b:
        receipt = await b.send_feedback("sample", {}, feedback_id="second")
        lease = await claim(b)
        assert (lease.generation, lease.deferrals) == (5, 2)
        with pytest.raises(FeedbackPendingError):
            await b.seal_feedback(lease, progress, feedback, after="first")
        seal = await b.seal_feedback(lease, progress, feedback, after="second")
        assert await b.seal_feedback(lease, progress, feedback, after="second") == seal
        with pytest.raises(StaleLeaseError):
            await b.complete(lease, progress, status(), finalization_id="wrong")
        assert await b.complete(lease, progress, status(), finalization_id=seal) == await b.complete(
            lease, progress, status(), finalization_id=seal
        )
        assert await b.send_feedback("sample", {}, feedback_id="second") == receipt
        with pytest.raises(ConflictError):
            await b.send_feedback("sample", {"changed": True}, feedback_id="second")
        with pytest.raises(SealedError):
            await b.send_feedback("sample", {}, feedback_id="third")
        assert [x.event["event_id"] for x in await b.history(feedback, "sample", after="first")] == ["second"]
        await b.abandon(lease)


async def test_expiry_abandon_cancel_race_and_stale_ticket():
    name = "qaparent" + uuid4().hex
    async with backend(name) as b:
        await b.publish(name + ".tasks", task())
        lease = await claim(b, lease_ms=100)
        current = await claim(b)
        assert current.generation == 3
        assert not await b._journal.change("sample", "claim", lease.token, 30000)
        with pytest.raises(StaleLeaseError):
            await b.settle(lease, Action.RENEW, delay_ms=500)
        await b.abandon(lease)
        await b.abandon(current)
        latest = await claim(b)
        assert latest.generation == 5
        cancel = {"task_id": "sample", "event_id": "cancel"}
        await b.publish(name + ".cancel", cancel)
        await b.publish(name + ".cancel", cancel)
        with pytest.raises(SealedError):
            await b.seal_feedback(latest, name + ".status", name + ".feedback")
        event = status() | {"result": {"text": "secret"}}
        offset = await b.complete(latest, name + ".status", event)
        assert await b.complete(latest, name + ".status", event) == offset
        assert (await b.latest(name + ".status", "sample")).event == status(state="cancelled")


async def test_history_stream_and_validation():
    name = "qaparent" + uuid4().hex
    progress = name + ".status"
    async with backend(name) as b:
        with pytest.raises(ValueError):
            await b.latest("other.status", "sample")
        with pytest.raises(ValueError):
            await b.publish(progress, status())
        await b.publish(name + ".tasks", task())
        lease = await claim(b)
        with pytest.raises(ValueError):
            await b.publish(progress, status() | {"task_id": "other"}, lease=lease)
        for i in range(65):
            await b.publish(progress, status(str(i), "running"), lease=lease)
        rows = await b.history(progress, "sample")
        assert len(rows) == 64
        with pytest.raises(CursorGapError) as caught:
            await b.history(progress, "sample", after="unknown")
        assert caught.value.earliest_event_id == "0"
        stream = b.subscribe(progress, "sample", after=rows[-1].event["event_id"])
        async with asyncio.timeout(20):
            assert (await anext(stream)).kind == "ready"
            assert (await anext(stream)).event_id == "64"
            read = asyncio.create_task(anext(stream))
            await asyncio.sleep(0.02)
            await b.complete(lease, progress, status())
            assert (await read).data == status()
            assert [item async for item in stream] == []
            assert [item.kind async for item in b.subscribe(progress, "sample", after="done")] == ["ready"]


async def test_outbox_recovery_after_publisher_loss():
    name = "qaparent" + uuid4().hex
    async with backend(name) as b:
        await b._stop_dispatch()
        with pytest.raises(TransientError):
            await b.ping()
        await b.publish(name + ".tasks", task())
        assert await b._journal.change("sample", "reserve", "ticket") == "ticket"
        await b._send("sample")
        # Simulate expiry of the publish deadline while the process was offline.
        await b._journal.db.zadd(b._journal.due, {"sample": 0})
    async with backend(name) as b:
        lease = await claim(b)
        assert lease.token == "ticket"
        await b.settle(lease, Action.DEAD_LETTER)
        assert await b._journal.db.zcard(b._journal.due) == 0
