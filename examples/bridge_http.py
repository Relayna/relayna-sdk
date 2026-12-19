"""Single-user, loopback demo. See docs/bridge.md for both server commands."""

import asyncio
import os
from contextlib import asynccontextmanager
from secrets import compare_digest

from fastapi import Depends, FastAPI, HTTPException, Request

from relayna.bridge import HTTPBridge

# Run this ordinary blocking endpoint separately, or point the worker at an
# existing read-only report endpoint with the same input and output.
reports = FastAPI()


@reports.post("/monthly")
async def monthly(payload: dict[str, str]):
    await asyncio.sleep(10)
    return {"summary": f"Report for {payload['month']}", "internal": "omitted"}


def create_app() -> FastAPI:
    token = os.environ["BRIDGE_ACCESS_TOKEN"]
    if not token or not token.isascii():
        raise ValueError("Set a non-empty ASCII access token")

    async def authorize(request: Request):
        if not compare_digest(request.headers.get("authorization", "").encode(), f"Bearer {token}".encode()):
            raise HTTPException(403)

    bridge = HTTPBridge(
        name=os.getenv("BRIDGE_NAME", "monthly-report"),
        descriptor={
            "version": "1.0",
            "title": "Monthly report",
            "input_schema": {
                "type": "object",
                "properties": {"month": {"type": "string", "minLength": 1, "maxLength": 32}},
                "required": ["month"],
            },
            "actions": [],
        },
        method="POST",
        url=os.getenv("REPORT_URL", "http://127.0.0.1:8091/monthly"),
        side_effects="read_only",
        result_field="summary",
        cancellation=True,
    )
    service = bridge.service

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        async with service, bridge, asyncio.TaskGroup() as workers:
            await service.ping()
            workers.create_task(service.run_forever(bridge.handle))
            try:
                yield
            finally:
                service.stop()

    app = FastAPI(lifespan=lifespan)
    app.include_router(service.router(), dependencies=[Depends(authorize)])
    return app
