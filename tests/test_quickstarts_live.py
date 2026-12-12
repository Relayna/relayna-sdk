"""Exercise the documented scripts without resetting the brokers between runs."""

import asyncio
import json
import os
import subprocess
import sys
from pathlib import Path

import httpx
import pytest

ROOT = Path(__file__).resolve().parents[1]


pytestmark = pytest.mark.skipif(
    os.environ.get("RELAYNA_TEST_QUICKSTARTS") != "1",
    reason="Set RELAYNA_TEST_QUICKSTARTS=1 with disposable quickstart services.",
)


@pytest.mark.parametrize("backend", ["rabbitmq", "spooltail"])
def test_quickstart_completes_twice_with_distinct_tasks(backend: str) -> None:
    script = ROOT / "examples" / f"quickstart_{backend}.py"
    task_ids = set()
    for _ in range(2):
        result = subprocess.run(
            [sys.executable, "-I", str(script)],
            capture_output=True,
            text=True,
            timeout=30,
        )
        assert result.returncode == 0, result.stderr
        event = json.loads(result.stdout)
        assert event["status"] == "completed"
        assert event["result"] == {"doubled": 42}
        assert isinstance(event["task_id"], str) and event["task_id"]
        task_ids.add(event["task_id"])
    assert len(task_ids) == 2


@pytest.mark.asyncio
async def test_rabbitmq_service_delivers_once_without_retry() -> None:
    guide = (ROOT / "docs/getting-started.md").read_text()
    section = guide.split("## End-To-End Service Example\n", 1)[1]
    snippet = section.split("```python\n", 1)[1].split("\n```", 1)[0]
    service = {}
    exec(snippet, service)
    app = service["app"]
    consumer = service["consumer"]
    rabbit = service["worker_rabbit"]
    observations = service["worker_observation_store"]
    try:
        async with (
            asyncio.timeout(20),
            app.router.lifespan_context(app),
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://test") as client,
            asyncio.TaskGroup() as tasks,
        ):
            await rabbit.initialize()
            tasks.create_task(consumer.run_forever())
            try:
                task_id = await service["publish_example"]()
                # Acknowledgment and status persistence happen on different connections.
                while True:
                    events = [event["event_type"] for event in await observations.get_history(task_id)]
                    assert "ConsumerRetryScheduled" not in events
                    assert "TaskHandlerFailed" not in events
                    response = await client.get(f"/status/{task_id}")
                    if "TaskMessageAcked" in events and response.status_code != 404:
                        response.raise_for_status()
                        result = response.json()["event"]
                        if result["status"] == "completed":
                            break
                    await asyncio.sleep(0.05)
                assert events.count("TaskMessageReceived") == 1
                assert events.count("TaskMessageAcked") == 1
                assert result["result"] == {"order_id": "ord-123"}
            finally:
                consumer.stop()
    finally:
        await rabbit.close()
        await observations.redis.aclose()
