"""Submit a task to Spooltail, run a worker, and read the terminal result."""

import asyncio
import os
from uuid import uuid4

from relayna_spooltail import SpooltailClient

from relayna.contracts import TaskEnvelope
from relayna.spooltail import (
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    spooltail_task_event,
    wait_for_spooltail_task,
)

TASK_TOPIC = "relayna.quickstart.tasks"
STATUS_TOPIC = "relayna.quickstart.status"


async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
    await context.publish_status(status="completed", result={"doubled": task.payload["number"] * 2})


async def main() -> None:
    task = TaskEnvelope(task_id=uuid4().hex, payload={"number": 21})
    target = os.getenv("SPOOLTAIL_TARGET", "127.0.0.1:7443")
    async with asyncio.timeout(15), SpooltailClient(target, tls=os.getenv("SPOOLTAIL_TLS") == "on") as client:
        worker = SpooltailTaskConsumer(
            client=client,
            handler=handle,
            task_topic=TASK_TOPIC,
            status_topic=STATUS_TOPIC,
        )
        await client.publish(TASK_TOPIC, spooltail_task_event(task))
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(worker.run_forever())
            try:
                event = await wait_for_spooltail_task(client, STATUS_TOPIC, task.task_id)
            finally:
                worker.stop()
        if event.status != "completed":
            raise RuntimeError(f"Task {task.task_id} ended with {event.status}")
        print(event.model_dump_json(include={"task_id", "status", "result"}))


if __name__ == "__main__":
    asyncio.run(main())
