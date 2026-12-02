from __future__ import annotations

import asyncio
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from relayna.spooltail import _process
from relayna.spooltail._process import SpooltailProcessProfile
from relayna.spooltail.worker import SpooltailTaskConsumer

pytestmark = pytest.mark.skipif(os.name != "posix", reason="process profile uses POSIX signals")

_PROCESS_SCRIPT = """
import json, os, pathlib, signal, sys, time

request = json.load(sys.stdin)
if request['task_id'] == 'next':
    print(json.dumps(request['payload']))
    sys.exit(0)

def on_term(*_):
    pathlib.Path(sys.argv[2]).write_text(str(time.monotonic()))
    if request['payload']['cooperate']:
        time.sleep(0.02)
        sys.exit(0)

signal.signal(signal.SIGTERM, on_term)
pathlib.Path(sys.argv[1]).write_text(str(os.getpid()))
while True:
    time.sleep(0.01)
"""


class _StaleLease(Exception):
    pass


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    actions = SimpleNamespace(RENEW="renew", RETRY="retry")
    monkeypatch.setitem(
        sys.modules, "relayna_spooltail", SimpleNamespace(SettlementAction=actions, StaleLeaseError=_StaleLease)
    )
    return AsyncMock()


def _lease(task_id: str = "first", *, generation: int = 1, **payload: object) -> SimpleNamespace:
    record = SimpleNamespace(event={"task_id": task_id, "payload": payload})
    return SimpleNamespace(generation=generation, record=record)


def _intent(mode: str) -> SimpleNamespace:
    return SimpleNamespace(event={"task_id": "first", "event_id": "cancel", "payload": {"mode": mode}})


async def _wait_for_pid(path: Path) -> int:
    return int(await _wait_for_file(path))


async def _wait_for_file(path: Path) -> str:
    async with asyncio.timeout(5):
        while not path.is_file() or not (value := path.read_text()):
            await asyncio.sleep(0.005)
    return value


@pytest.mark.parametrize("mode", ["graceful", "hard", "auto"])
@pytest.mark.asyncio
async def test_active_process_cancellation_and_next_task(client: AsyncMock, tmp_path: Path, mode: str) -> None:
    ready, signaled = tmp_path / "ready", tmp_path / "signaled"
    profile = SpooltailProcessProfile(sys.executable, ("-c", _PROCESS_SCRIPT, str(ready), str(signaled)))
    worker = SpooltailTaskConsumer(
        client=client, profile=profile, cancel_topic="control", cancel_check_seconds=0.005, cancel_grace_seconds=0.12
    )
    client.claim.side_effect = [_lease(cooperate=mode == "graceful"), _lease("next", answer=42)]
    client.latest.return_value = None

    run = asyncio.create_task(worker.run_once())
    try:
        pid = await _wait_for_pid(ready)
        client.latest.return_value = _intent(mode)
        assert await asyncio.wait_for(run, timeout=5)
    finally:
        if not run.done():
            run.cancel()
            await asyncio.gather(run, return_exceptions=True)

    completed_at = time.monotonic()
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
    assert client.complete.await_args.args[2]["status"] == "cancelled"
    if mode == "hard":
        assert not signaled.exists()
    else:
        assert signaled.exists()
    if mode == "auto":
        assert completed_at - float(signaled.read_text()) >= 0.10

    client.latest.return_value = None
    assert await worker.run_once()
    event = client.complete.await_args.args[2]
    assert (event["status"], event["result"]) == ("completed", {"answer": 42})


@pytest.mark.parametrize("during_graceful_stop", [False, True])
@pytest.mark.asyncio
async def test_lease_loss_force_stops_local_process_without_settlement(
    client: AsyncMock, tmp_path: Path, during_graceful_stop: bool
) -> None:
    class StaleLease(Exception):
        pass

    ready, signaled = tmp_path / "ready", tmp_path / "signaled"
    profile = SpooltailProcessProfile(sys.executable, ("-c", _PROCESS_SCRIPT, str(ready), str(signaled)))
    worker = SpooltailTaskConsumer(client=client, profile=profile, cancel_topic="control", lease_ms=30)
    client.claim.return_value = _lease(cooperate=False)

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1 or not during_graceful_stop:
            return None
        await _wait_for_pid(ready)
        return _intent("graceful")

    async def renew(*args: object, **kwargs: object) -> None:
        await _wait_for_file(signaled if during_graceful_stop else ready)
        raise StaleLease

    client.latest.side_effect = intent
    client.settle.side_effect = renew
    with pytest.raises(StaleLease):
        await asyncio.wait_for(worker.run_once(), timeout=5)
    with pytest.raises(ProcessLookupError):
        os.kill(int(ready.read_text()), 0)
    assert signaled.exists() is during_graceful_stop
    client.complete.assert_not_awaited()


@pytest.mark.parametrize("previous_started", [False, True])
@pytest.mark.asyncio
async def test_reclaimed_process_task_checks_for_unconfirmed_previous_start(
    client: AsyncMock, previous_started: bool
) -> None:
    profile = SpooltailProcessProfile(sys.executable, ("-c", "raise SystemExit(5)"))
    worker = SpooltailTaskConsumer(client=client, profile=profile, cancel_topic="control")
    client.claim.return_value = _lease(generation=2)
    prior = SimpleNamespace(event={"meta": {"spooltail_process": True}}) if previous_started else None
    client.latest.side_effect = [prior, _intent("hard")]

    assert await worker.run_once()
    client.publish.assert_not_awaited()
    event = client.complete.await_args.args[2]
    if previous_started:
        assert event["status"] == "failed"
        assert event["message"] == "The previous task process could not be confirmed stopped"
    else:
        assert event["status"] == "cancelled"


@pytest.mark.parametrize(
    ("program", "message"),
    [
        ("raise SystemExit(3)", "Task process exited unsuccessfully"),
        ("print('[]')", "Task process returned an invalid result"),
        ("import time; time.sleep(15)", "Task process timed out"),
    ],
)
@pytest.mark.asyncio
async def test_process_failure_is_reported(client: AsyncMock, program: str, message: str) -> None:
    profile = SpooltailProcessProfile(sys.executable, ("-c", program), timeout_seconds=1)
    worker = SpooltailTaskConsumer(client=client, profile=profile)
    client.claim.return_value = _lease()
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    event = client.complete.await_args.args[2]
    assert (event["status"], event["message"]) == ("failed", message)


@pytest.mark.asyncio
async def test_process_start_failure_is_reported(client: AsyncMock, tmp_path: Path) -> None:
    profile = SpooltailProcessProfile(str(tmp_path / "missing-executable"))
    worker = SpooltailTaskConsumer(client=client, profile=profile)
    client.claim.return_value = _lease()
    assert await worker.run_once()
    event = client.complete.await_args.args[2]
    assert event["status"] == "failed"
    assert event["message"] == "Task process could not be started"


@pytest.mark.parametrize(
    ("mode", "signal_method", "error"),
    [("hard", "kill", None), ("hard", "kill", PermissionError), ("graceful", "terminate", PermissionError)],
)
@pytest.mark.asyncio
async def test_cancellation_reports_unconfirmed_stop(
    client: AsyncMock, monkeypatch: pytest.MonkeyPatch, mode: str, signal_method: str, error: type[Exception] | None
) -> None:
    started, exchange_cancelled = asyncio.Event(), asyncio.Event()

    async def communicate(*args: object) -> tuple[bytes, bytes]:
        try:
            started.set()
            await asyncio.Future()
            raise AssertionError("test exchange should be cancelled")
        finally:
            exchange_cancelled.set()

    send_signal = Mock(side_effect=error)
    process = SimpleNamespace(communicate=communicate, **{signal_method: send_signal})
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    monkeypatch.setattr(_process, "_STOP_TIMEOUT_SECONDS", 0.01)

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return None
        await started.wait()
        return _intent(mode)

    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    worker = SpooltailTaskConsumer(
        client=client, profile=SpooltailProcessProfile(sys.executable), cancel_topic="control"
    )
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    send_signal.assert_called_once_with()
    assert exchange_cancelled.is_set()
    event = client.complete.await_args.args[2]
    assert (event["status"], event["message"]) == ("failed", "Task process could not be confirmed stopped")


@pytest.mark.asyncio
async def test_hard_cancellation_racing_spawn_stops_the_process(
    client: AsyncMock, monkeypatch: pytest.MonkeyPatch
) -> None:
    spawning, spawned = asyncio.Event(), asyncio.Event()
    process = SimpleNamespace(kill=Mock(), communicate=AsyncMock(return_value=(b"", b"")))

    async def spawn(*args: object, **kwargs: object) -> SimpleNamespace:
        spawning.set()
        await spawned.wait()
        return process

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return None
        await spawning.wait()
        asyncio.get_running_loop().call_later(0.02, spawned.set)
        return _intent("hard")

    monkeypatch.setattr(asyncio, "create_subprocess_exec", spawn)
    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    worker = SpooltailTaskConsumer(
        client=client, profile=SpooltailProcessProfile(sys.executable), cancel_topic="control"
    )
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    process.kill.assert_called_once_with()
    process.communicate.assert_awaited_once_with()
    assert client.complete.await_args.args[2]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_lease_loss_awaits_force_stop_confirmation(client: AsyncMock, monkeypatch: pytest.MonkeyPatch) -> None:
    started, killed, reaped, lease_lost = (asyncio.Event() for _ in range(4))

    class StaleLease(Exception):
        pass

    async def communicate(*args: object) -> tuple[bytes, bytes]:
        started.set()
        await reaped.wait()
        return b"", b""

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return None
        await started.wait()
        return _intent("hard")

    async def renew(*args: object, **kwargs: object) -> None:
        await killed.wait()
        lease_lost.set()
        raise StaleLease

    process = SimpleNamespace(kill=killed.set, communicate=communicate)
    monkeypatch.setattr(asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    client.settle.side_effect = renew
    worker = SpooltailTaskConsumer(
        client=client, profile=SpooltailProcessProfile(sys.executable), cancel_topic="control", lease_ms=30
    )
    run = asyncio.create_task(worker.run_once())
    try:
        await asyncio.wait_for(lease_lost.wait(), timeout=5)
        await asyncio.sleep(0.02)
        assert not run.done()
    finally:
        reaped.set()
        with pytest.raises(StaleLease):
            await asyncio.wait_for(run, timeout=5)
    client.complete.assert_not_awaited()


def test_invalid_process_profile_and_grace_period(client: AsyncMock) -> None:
    with pytest.raises(ValueError, match="absolute executable"):
        SpooltailProcessProfile("relative-executable")
    with pytest.raises(ValueError, match="finite and positive"):
        SpooltailProcessProfile(sys.executable, timeout_seconds=float("inf"))
    with pytest.raises(ValueError, match="cancel_grace_seconds"):
        SpooltailTaskConsumer(client=client, handler=AsyncMock(), cancel_grace_seconds=0)


@pytest.mark.asyncio
async def test_local_auto_waits_for_cooperative_cleanup(client: AsyncMock) -> None:
    handler_started, cleaned = asyncio.Event(), asyncio.Event()

    async def handle(*args: object) -> None:
        try:
            handler_started.set()
            await asyncio.Future()
        finally:
            await asyncio.sleep(0.01)
            cleaned.set()

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return None
        await handler_started.wait()
        return _intent("auto")

    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="control", cancel_grace_seconds=0.001)
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    assert cleaned.is_set()
    assert client.complete.await_args.args[2]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_unsupported_active_hard_intent_does_not_interrupt_local_work(client: AsyncMock) -> None:
    handler_started, intent_read = asyncio.Event(), asyncio.Event()

    async def handle(*args: object) -> None:
        handler_started.set()
        await intent_read.wait()
        await asyncio.sleep(0)

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return SimpleNamespace(event={"event_id": "other"})
        if client.latest.await_count == 2:
            return _intent("invalid")
        await handler_started.wait()
        intent_read.set()
        return _intent("hard")

    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="control", cancel_check_seconds=0.001)
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    assert client.complete.await_args.args[2]["status"] == "completed"


@pytest.mark.asyncio
async def test_normal_completion_can_win_the_cancellation_race(client: AsyncMock) -> None:
    started, complete = asyncio.Event(), asyncio.Event()

    async def handle(*args: object) -> None:
        started.set()
        await complete.wait()

    async def intent(*args: object) -> SimpleNamespace | None:
        if client.latest.await_count == 1:
            return None
        await started.wait()
        complete.set()
        await asyncio.sleep(0)
        return _intent("graceful")

    client.claim.return_value = _lease()
    client.latest.side_effect = intent
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="control")
    assert await asyncio.wait_for(worker.run_once(), timeout=5)
    assert client.complete.await_args.args[2]["status"] == "completed"
