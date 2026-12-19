"""Optional authenticated, receive-only task status subscription."""

from __future__ import annotations

import asyncio
import math
from collections.abc import Awaitable, Callable
from contextlib import aclosing, suppress

from fastapi import APIRouter, Path, Query, WebSocket, WebSocketDisconnect

from .._portable_types import CursorGapError, SubscriptionError, TransientError
from ..contracts.task import _TASK_ID_PATTERN
from ..service import RelaynaService


async def _forward(socket: WebSocket, service: RelaynaService, task_id: str, after: str | None, timeout: float) -> None:
    async def send(event: str, data: dict) -> None:
        async with asyncio.timeout(timeout):
            await socket.send_json({"event": event, "data": data})

    try:
        async with aclosing(service._client().subscribe(f"{service.name}.status", task_id, after=after)) as stream:
            async for item in stream:
                if item.kind == "status" and item.data.get("task_id") != task_id:
                    raise SubscriptionError
                await send(item.kind, item.data)
    except CursorGapError as gap:
        await send("gap", {"earliest_event_id": gap.earliest_event_id})
    except (TransientError, SubscriptionError):
        await send("error", {"error": "Subscription unavailable"})


def status_websocket_router(
    service: RelaynaService, *, authorize: Callable[[WebSocket, str], Awaitable[bool]], send_timeout_seconds: float = 5
) -> APIRouter:
    """Subscribe to one service and one task. Check identity, Origin and task access in authorize."""
    if (
        not callable(authorize)
        or type(send_timeout_seconds) not in (float, int)
        or not math.isfinite(send_timeout_seconds)
        or send_timeout_seconds <= 0
    ):
        raise ValueError("Provide authorization and a positive send timeout")
    router = APIRouter()

    @router.websocket("/ws/{task_id}")
    async def subscribe(
        socket: WebSocket,
        task_id: str = Path(pattern=_TASK_ID_PATTERN),
        after: str | None = Query(default=None, min_length=1, max_length=512),
    ) -> None:
        if await authorize(socket, task_id) is not True:
            await socket.close(code=1008)
            return
        await socket.accept()
        # Always observe peer disconnect, including while no broker events are arriving.
        writer = asyncio.create_task(_forward(socket, service, task_id, after, send_timeout_seconds))
        reader = asyncio.create_task(socket.receive())
        code = 1000
        try:
            await asyncio.wait({writer, reader}, return_when=asyncio.FIRST_COMPLETED)
            if reader.done():
                if reader.result()["type"] == "websocket.disconnect":
                    return
                code = 1008
            else:
                writer.result()
        except TimeoutError:
            code = 1013
        except WebSocketDisconnect:
            return
        finally:
            reader.cancel()
            writer.cancel()
            await asyncio.gather(reader, writer, return_exceptions=True)
        with suppress(WebSocketDisconnect, TimeoutError):
            async with asyncio.timeout(send_timeout_seconds):
                await socket.close(code=code)

    return router
