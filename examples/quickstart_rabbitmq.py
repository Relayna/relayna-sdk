"""Publish one RabbitMQ task, process it, and read its result from Redis."""

import asyncio
import json
import os
from uuid import uuid4

from redis.asyncio import Redis

from relayna.consumer import TaskConsumer, TaskContext
from relayna.contracts import TaskEnvelope
from relayna.observability import StatusHubStoredEvent
from relayna.rabbitmq import RelaynaRabbitClient
from relayna.status import RedisStatusStore, StatusHub
from relayna.topology import SharedTasksSharedStatusTopology


async def main() -> None:
    task_id = uuid4().hex
    # Isolate concurrent demos and let RabbitMQ expire unused queues after one minute.
    topology = SharedTasksSharedStatusTopology(
        rabbitmq_url=os.getenv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
        tasks_exchange="relayna.quickstart.tasks",
        tasks_queue=f"relayna.quickstart.tasks.{task_id}",
        tasks_routing_key=task_id,
        task_queue_kwargs={"x-expires": 60_000},
        status_exchange="relayna.quickstart.status",
        status_queue=f"relayna.quickstart.status.{task_id}",
        status_use_streams=False,
        status_queue_ttl_ms=60_000,
    )
    rabbit = RelaynaRabbitClient(topology=topology)

    async def handle(task: TaskEnvelope, context: TaskContext) -> None:
        await context.publish_status(status="completed", result={"doubled": task.payload["number"] * 2})
        worker.stop()

    async def stop_after_result(event: object) -> None:
        if isinstance(event, StatusHubStoredEvent) and event.task_id == task_id and event.status == "completed":
            hub.stop()

    redis_url = os.getenv("REDIS_URL", "redis://127.0.0.1:6379/0")
    async with asyncio.timeout(15), Redis.from_url(redis_url) as redis:
        store = RedisStatusStore(redis, prefix="relayna-quickstart", ttl_seconds=60)
        worker = TaskConsumer(rabbitmq=rabbit, handler=handle)
        hub = StatusHub(rabbitmq=rabbit, store=store, prefetch=1, observation_sink=stop_after_result)
        try:
            await rabbit.initialize()
            await rabbit.publish_task(TaskEnvelope(task_id=task_id, payload={"number": 21}))
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(worker.run_forever())
                tasks.create_task(hub.run_forever())

            event = await store.get_latest(task_id)
            if not event or event["task_id"] != task_id or event["status"] != "completed":
                raise RuntimeError(f"Missing result for {task_id}")
            print(json.dumps({"task_id": task_id, "status": event["status"], "result": event["result"]}))
        finally:
            await rabbit.close()


if __name__ == "__main__":
    asyncio.run(main())
