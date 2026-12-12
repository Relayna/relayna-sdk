"""Exercise the published onboarding paths without opening broker connections."""

import json
import runpy
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from relayna.contracts import StatusEventEnvelope, TaskEnvelope
from relayna.observability import StatusHubStoredEvent

ROOT = Path(__file__).resolve().parents[1]


def python_block(path: str, heading: str) -> str:
    section = (ROOT / path).read_text().split(f"## {heading}\n", 1)[1]
    return section.split("```python\n", 1)[1].split("\n```", 1)[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("heading", ["End-To-End Service Example", "Worker Setup"])
async def test_rabbitmq_guide_handlers_accept_an_envelope_and_context(heading):
    snippet = python_block("docs/getting-started.md", heading)
    namespace = {}
    # Construct the examples without starting their network loops.
    exec(snippet.removesuffix("\nasyncio.run(main())"), namespace)
    assert "x-consumer-timeout" not in namespace["topology"].task_queue_arguments()
    task = TaskEnvelope(task_id="demo", payload={"order_id": "abc"})
    context = AsyncMock()
    await namespace["handle_task"](task, context)
    context.publish_status.assert_awaited_once_with(status="completed", result={"order_id": "abc"})


def test_readme_quickstart_supports_default_classic_task_queues():
    namespace = {}
    exec(python_block("README.md", "Quickstart"), namespace)
    assert "x-consumer-timeout" not in namespace["topology"].task_queue_arguments()


@pytest.mark.asyncio
async def test_rabbitmq_quickstart_reads_its_own_completed_task(monkeypatch, capsys):
    import relayna.consumer
    import relayna.rabbitmq
    import relayna.status

    rabbit = AsyncMock()
    worker = Mock()
    hub = Mock()
    store = AsyncMock()
    context = AsyncMock()
    monkeypatch.setattr(relayna.rabbitmq, "RelaynaRabbitClient", Mock(return_value=rabbit))
    monkeypatch.setattr(relayna.status, "RedisStatusStore", Mock(return_value=store))
    monkeypatch.setattr(relayna.consumer, "TaskConsumer", Mock(return_value=worker))
    monkeypatch.setattr(relayna.status, "StatusHub", Mock(return_value=hub))
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")

    async def process():
        task = rabbit.publish_task.await_args.args[0]
        await relayna.consumer.TaskConsumer.call_args.kwargs["handler"](task, context)

    async def store_result():
        task_id = rabbit.publish_task.await_args.args[0].task_id
        observe = relayna.status.StatusHub.call_args.kwargs["observation_sink"]
        await observe(StatusHubStoredEvent("another-task", "other", "completed"))
        await observe(StatusHubStoredEvent(task_id, "started", "processing"))
        hub.stop.assert_not_called()
        store.get_latest.return_value = {"task_id": task_id, **context.publish_status.await_args.kwargs}
        await observe(StatusHubStoredEvent(task_id, "done", "completed"))

    worker.run_forever = process
    hub.run_forever = store_result
    example = runpy.run_path(str(ROOT / "examples/quickstart_rabbitmq.py"))
    await example["main"]()
    task_id = rabbit.publish_task.await_args.args[0].task_id
    store.get_latest.assert_awaited_once_with(task_id)
    assert json.loads(capsys.readouterr().out) == {"task_id": task_id, "status": "completed", "result": {"doubled": 42}}
    worker.stop.assert_called_once()
    hub.stop.assert_called_once()
    rabbit.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_rabbitmq_quickstart_closes_connection_after_setup_failure(monkeypatch):
    import relayna.rabbitmq

    rabbit = AsyncMock()
    rabbit.initialize.side_effect = ConnectionError("unreachable")
    monkeypatch.setattr(relayna.rabbitmq, "RelaynaRabbitClient", Mock(return_value=rabbit))
    monkeypatch.setenv("REDIS_URL", "redis://localhost:6379/0")
    example = runpy.run_path(str(ROOT / "examples/quickstart_rabbitmq.py"))
    with pytest.raises(ConnectionError, match="unreachable"):
        await example["main"]()
    rabbit.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
async def test_spooltail_quickstart_stops_after_terminal_status(monkeypatch, capsys, status):
    import relayna.spooltail

    client = AsyncMock()
    client.__aenter__.return_value = client
    monkeypatch.setitem(sys.modules, "relayna_spooltail", SimpleNamespace(SpooltailClient=Mock(return_value=client)))
    worker = Mock(run_forever=AsyncMock())
    monkeypatch.setattr(relayna.spooltail, "SpooltailTaskConsumer", Mock(return_value=worker))

    async def wait(broker, topic, task_id):
        assert broker is client
        assert topic == relayna.spooltail.SpooltailTaskConsumer.call_args.kwargs["status_topic"]
        task = TaskEnvelope.model_validate(client.publish.await_args.args[1])
        assert task_id == task.task_id
        context = AsyncMock()
        await relayna.spooltail.SpooltailTaskConsumer.call_args.kwargs["handler"](task, context)
        context.publish_status.assert_awaited_once_with(status="completed", result={"doubled": 42})
        return StatusEventEnvelope(task_id=task_id, status=status, result={"doubled": 42})

    monkeypatch.setattr(relayna.spooltail, "wait_for_spooltail_task", wait)
    example = runpy.run_path(str(ROOT / "examples/quickstart_spooltail.py"))
    ids = set()
    for _ in range(2):
        if status == "completed":
            await example["main"]()
            event = json.loads(capsys.readouterr().out)
            assert event["status"] == status
            assert event["result"] == {"doubled": 42}
        else:
            with pytest.raises(RuntimeError, match=status):
                await example["main"]()
        ids.add(client.publish.await_args.args[1]["task_id"])
    assert len(ids) == 2
    assert worker.stop.call_count == 2
    assert client.__aexit__.await_count == 2
