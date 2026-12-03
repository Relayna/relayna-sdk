from __future__ import annotations

import re
from collections.abc import Callable
from typing import TYPE_CHECKING

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel, ConfigDict

from .contracts import _TASK_ID_PATTERN, SpooltailCancellationMode
from .feedback import SpooltailFeedbackError, SpooltailFeedbackSession, SpooltailFeedbackUncertain

if TYPE_CHECKING:
    from httpx import AsyncClient
    from relayna_spooltail import SpooltailClient  # ty: ignore[unresolved-import]

_CANCEL_EVENT_ID = "cancel"


class _CancelRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: SpooltailCancellationMode = "graceful"


async def request_spooltail_cancellation(
    client: AsyncClient, task_id: str, *, mode: SpooltailCancellationMode | None = None
) -> None:
    """Request durable cancellation using a client configured for the SDK service."""
    if re.fullmatch(_TASK_ID_PATTERN, task_id) is None:
        raise ValueError("Invalid Spooltail task ID")
    path = f"/tasks/{task_id}/cancel"
    response = await client.post(path) if mode is None else await client.post(path, json={"mode": mode})
    response.raise_for_status()


def _register_cancellation_route(
    router: APIRouter,
    get_client: Callable[[], SpooltailClient],
    task_topic: str,
    status_topic: str,
    cancel_topic: str,
    modes: tuple[SpooltailCancellationMode, ...],
    websocket_url: str | None,
) -> None:
    @router.post("/tasks/{task_id}/cancel", status_code=202)
    async def cancel_task(task_id: str, request: _CancelRequest | None = None) -> dict[str, str]:
        mode = request.mode if request is not None else "graceful"
        if mode not in modes:
            raise HTTPException(status_code=422, detail=f"Cancellation mode {mode!r} is not supported")
        if websocket_url is None:
            await _request_graceful(get_client(), task_topic, status_topic, cancel_topic, task_id)
        else:
            await _request_mode(get_client, websocket_url, task_topic, status_topic, cancel_topic, task_id, mode)
        return {"task_id": task_id}


async def _request_graceful(
    client: SpooltailClient, task_topic: str, status_topic: str, cancel_topic: str, task_id: str
) -> None:
    from grpc import StatusCode  # ty: ignore[unresolved-import]
    from grpc.aio import AioRpcError  # ty: ignore[unresolved-import]
    from relayna_spooltail import ConflictError  # ty: ignore[unresolved-import]

    try:
        # The standalone route has always returned a conflict for an observed terminal task.
        status = await client.latest(status_topic, task_id)
        if status is not None and str(status.event.get("status")).lower() in {"completed", "failed", "cancelled"}:
            raise HTTPException(status_code=409, detail="Task is already terminal")
        request_cancellation = getattr(type(client), "request_cancellation", None)
        if request_cancellation is not None:
            try:
                await request_cancellation(
                    client, task_topic, task_id, status_topic=status_topic, cancel_topic=cancel_topic
                )
                return
            except AioRpcError as exc:
                if exc.code() != StatusCode.UNIMPLEMENTED:
                    if exc.code() == StatusCode.NOT_FOUND:
                        raise HTTPException(status_code=404, detail="Task was not found") from exc
                    if exc.code() == StatusCode.INVALID_ARGUMENT:
                        raise HTTPException(status_code=422, detail="Invalid cancellation request") from exc
                    raise

        if await client.latest(task_topic, task_id) is None:
            raise HTTPException(status_code=404, detail="Task was not found")
        await client.publish(cancel_topic, {"task_id": task_id, "event_id": _CANCEL_EVENT_ID})
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail="Task is terminal or has a conflicting cancellation") from exc
    except AioRpcError as exc:
        if exc.code() == StatusCode.INVALID_ARGUMENT:
            raise HTTPException(status_code=422, detail="Invalid cancellation request") from exc
        raise HTTPException(status_code=503, detail="Spooltail could not confirm cancellation") from exc


async def _request_mode(
    get_client: Callable[[], SpooltailClient],
    url: str,
    task_topic: str,
    status_topic: str,
    cancel_topic: str,
    task_id: str,
    mode: SpooltailCancellationMode,
) -> None:
    from grpc.aio import AioRpcError  # ty: ignore[unresolved-import]

    try:
        async with SpooltailFeedbackSession(
            url, task_topic=task_topic, status_topic=status_topic, feedback_topic=cancel_topic
        ) as session:
            await session.send_feedback(task_id, {"mode": mode}, feedback_id=_CANCEL_EVENT_ID)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid cancellation request") from exc
    except SpooltailFeedbackUncertain as exc:
        raise HTTPException(
            status_code=429 if exc.status == 429 else 503, detail="Spooltail could not confirm cancellation"
        ) from exc
    except SpooltailFeedbackError as exc:
        if exc.status == 404:
            raise HTTPException(status_code=404, detail="Task was not found") from exc
        if exc.status == 409:
            if mode == "graceful":
                try:
                    record = await get_client().latest(cancel_topic, task_id)
                except AioRpcError as read_error:
                    raise HTTPException(
                        status_code=503, detail="Spooltail could not confirm cancellation"
                    ) from read_error
                if record is not None and record.event == {"task_id": task_id, "event_id": _CANCEL_EVENT_ID}:
                    return
            raise HTTPException(status_code=409, detail="Task is terminal or has a conflicting cancellation") from exc
        if exc.status == 429:
            raise HTTPException(status_code=429, detail="Spooltail cancellation capacity exceeded") from exc
        if exc.status == 400 and exc.feedback_id is not None:
            raise HTTPException(status_code=422, detail="Invalid cancellation request") from exc
        raise HTTPException(status_code=503, detail="Spooltail could not confirm cancellation") from exc
