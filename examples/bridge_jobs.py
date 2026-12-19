"""Read-only HTTP job with upstream deduplication. See docs/bridge.md for setup."""

import asyncio
import os
from uuid import uuid4

import httpx
from fastapi import FastAPI, Header, Response
from redis.asyncio import Redis

from relayna.bridge import JobBridge, JobPending, RedisCheckpointStore
from relayna.consumer import RetryPolicy

# Demo server only. A real upstream must keep its key mapping across restarts.
reports = FastAPI()
jobs: dict[str, str] = {}
results: dict[str, str] = {}
pending: set[str] = set()


@reports.post("/reports", status_code=202)
async def start(payload: dict[str, str], idempotency_key: str = Header()) -> dict[str, str]:
    handle = jobs.setdefault(idempotency_key, uuid4().hex)
    if handle not in results:
        results[handle] = "Report for " + payload["month"]
        pending.add(handle)
    return {"job": handle}


@reports.get("/reports")
async def status(job: str, response: Response) -> dict[str, str]:
    if job in pending:
        pending.remove(job)
        response.status_code = 202
        return {"status": "running"}
    return {"summary": results[job]}


async def main() -> None:
    async with (
        Redis.from_url(os.environ["BRIDGE_REDIS_URL"], socket_timeout=5) as redis,
        httpx.AsyncClient(base_url=os.getenv("REPORT_SERVER", "http://127.0.0.1:8093"), trust_env=False) as client,
    ):

        async def submit(arguments: dict, key: str) -> str:
            response = await client.post("/reports", json=arguments, headers={"Idempotency-Key": key})
            return response.raise_for_status().json()["job"]

        async def poll(handle: str) -> str | JobPending:
            response = await client.get("/reports", params={"job": handle})
            if response.status_code == 202:
                return JobPending()
            return response.raise_for_status().json()["summary"]

        bridge = JobBridge(
            name=os.getenv("BRIDGE_NAME", "report-jobs"),
            descriptor={
                "version": "1.0",
                "title": "Monthly report",
                "input_schema": {"type": "object", "properties": {"month": {"type": "string"}}, "required": ["month"]},
                "actions": [],
            },
            deployment="demo",
            operation_version="1",
            side_effects="read_only",
            submit=submit,
            poll=poll,
            idempotent_submit=True,
            checkpoints=RedisCheckpointStore(redis),
            poll_interval_ms=500,
            max_polls=20,
            timeout_seconds=30,
            retry_policy=RetryPolicy(max_retries=2, delay_ms=250),
            lease_ms=2000,
        )
        service = bridge.service
        async with asyncio.timeout(45), service, bridge, asyncio.TaskGroup() as tasks:
            task_id = os.getenv("REPORT_TASK_ID") or uuid4().hex
            await service.submit(task_id, {"month": "2026-11"})
            print("Submitted", task_id)
            tasks.create_task(service.run_forever(bridge.handle))
            try:
                while True:
                    record = await service.latest(task_id)
                    if record and record.event["status"] != "running":
                        if record.event["status"] != "completed":
                            raise RuntimeError(f"Check status for task {task_id}")
                        print(record.event["result"]["text"])
                        return
                    await asyncio.sleep(0.1)
            finally:
                service.stop()


if __name__ == "__main__":
    asyncio.run(main())
