"""Approve a change to a local demo order. Neither HTTP app listens on a network port."""

import asyncio
import os
import secrets
from uuid import uuid4

import httpx
from fastapi import FastAPI, Request
from redis.asyncio import Redis

from relayna.bridge import EffectBridge, RedisCheckpointStore
from relayna.consumer import RetryPolicy

# This legacy API has no task model, approval logic or deduplication.
legacy = FastAPI()
changes: list[str] = []


@legacy.post("/ship")
async def ship(payload: dict[str, str]) -> dict[str, str]:
    changes.append(payload["order"])
    return {"message": "Shipment scheduled"}


async def main() -> None:
    task_id = uuid4().hex
    order = {"order": "DEMO-42"}
    reviewer = secrets.token_urlsafe(32)

    # The demo trusts just one local task, order and reviewer.
    async def authorize(task: str, arguments: dict) -> bool:
        return task == task_id and arguments == order

    async def can_review(request: Request, task: str, command: dict) -> bool:
        return task == task_id and request.headers.get("Authorization") == f"Bearer {reviewer}"

    async with (
        Redis.from_url(os.environ["BRIDGE_REDIS_URL"], socket_timeout=5) as redis,
        httpx.AsyncClient(transport=httpx.ASGITransport(app=legacy), base_url="http://legacy") as remote,
    ):

        async def dispatch(arguments: dict, key: str) -> str:
            response = await remote.post("/ship", json=arguments)
            return response.raise_for_status().json()["message"]

        bridge = EffectBridge(
            name=os.getenv("BRIDGE_NAME", "demo-shipments"),
            deployment="demo",
            operation_version="1",
            descriptor={
                "version": "1.0",
                "title": "Schedule a shipment",
                "input_schema": {"type": "object", "properties": {"order": {"type": "string"}}, "required": ["order"]},
                "actions": [],
            },
            side_effects="external",
            checkpoints=RedisCheckpointStore(redis),
            authorize=authorize,
            dispatch=dispatch,
            approval_prompt="Ship demo order DEMO-42?",
            authorize_interaction=can_review,
            retry_policy=RetryPolicy(max_retries=2, delay_ms=250),
        )
        service = bridge.service
        app = FastAPI()
        app.include_router(service.router())
        async with (
            service,
            bridge,
            httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://demo") as client,
            asyncio.timeout(120),
            asyncio.TaskGroup() as workers,
        ):
            await service.submit(task_id, order)
            workers.create_task(service.run_forever(bridge.handle))
            try:
                answered = False
                while True:
                    record = await service.latest(task_id)
                    if record and record.event["status"] in ("completed", "failed", "cancelled"):
                        print(record.event["status"], record.event.get("result") or record.event["meta"])
                        return
                    if record and record.event["status"] == "waiting_for_approval" and not answered:
                        state = record.event["meta"]["interaction"]
                        question = state["question"]
                        answer = await asyncio.to_thread(input, question["prompt"] + " [y/N] ")
                        receipt = await client.post(
                            f"/tasks/{task_id}/interactions",
                            headers={"Authorization": f"Bearer {reviewer}"},
                            json={
                                "interaction_id": uuid4().hex,
                                "action": "approve",
                                "question_id": question["id"],
                                "expected_revision": state["revision"],
                                "input": {"approved": answer.strip().lower() == "y"},
                            },
                        )
                        receipt.raise_for_status()
                        answered = True
                    await asyncio.sleep(0.1)
            finally:
                service.stop()


if __name__ == "__main__":
    asyncio.run(main())
