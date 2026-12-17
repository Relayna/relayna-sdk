"""HTTP admission to a configured service's private feedback journal."""

from __future__ import annotations

import re
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any

from fastapi import APIRouter, HTTPException, Path, Request

from ..contracts import ConversationDescriptor, InteractionCommand, InteractionDescriptor, InteractionReceipt
from .contracts import _TASK_ID_PATTERN
from .feedback import _MAX_COMMAND_BYTES, SpooltailFeedbackError, SpooltailFeedbackSession

if TYPE_CHECKING:
    from httpx import AsyncClient

_InteractionAuthorization = Callable[[Request, str, dict[str, Any]], Awaitable[bool]]


async def request_spooltail_interaction(
    client: AsyncClient, task_id: str, command: InteractionCommand | dict[str, Any]
) -> InteractionReceipt:
    """Post through an authenticated service client. Reuse the ID and input on retry."""
    if re.fullmatch(_TASK_ID_PATTERN, task_id) is None:
        raise ValueError("Invalid Spooltail task ID")
    command = InteractionCommand.model_validate(command)
    response = await client.post(f"/tasks/{task_id}/interactions", json=command.model_dump())
    response.raise_for_status()
    receipt = InteractionReceipt.model_validate_json(response.content)
    if response.status_code != 202 or receipt.task_id != task_id or receipt.interaction_id != command.interaction_id:
        raise ValueError("Unexpected interaction receipt")
    return receipt


async def _read_command(
    request: Request, descriptor: InteractionDescriptor, conversation: ConversationDescriptor | None
) -> InteractionCommand:
    if request.headers.get("content-type", "").partition(";")[0].strip().lower() != "application/json":
        raise HTTPException(status_code=422, detail="Expected a JSON interaction command")
    # Bound the body even when the caller streams it without a Content-Length.
    body = bytearray()
    async for chunk in request.stream():
        if len(body) + len(chunk) > _MAX_COMMAND_BYTES:
            raise HTTPException(status_code=422, detail="Interaction exceeds the feedback limit")
        body.extend(chunk)
    try:
        command = InteractionCommand.model_validate_json(body)
        if conversation is None:
            descriptor.validate_command(command)
        else:
            conversation.validate_command(descriptor, command)
        return command
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Invalid interaction command") from exc


def _register_interaction_route(
    router: APIRouter,
    url: str,
    task_topic: str,
    status_topic: str,
    feedback_topic: str,
    descriptor: InteractionDescriptor,
    authorize: _InteractionAuthorization,
    conversation: ConversationDescriptor | None,
) -> None:
    @router.post(
        "/tasks/{task_id}/interactions",
        status_code=202,
        openapi_extra={
            "requestBody": {
                "required": True,
                "content": {"application/json": {"schema": InteractionCommand.model_json_schema()}},
            }
        },
    )
    async def submit_interaction(request: Request, task_id: str = Path(pattern=_TASK_ID_PATTERN)) -> InteractionReceipt:
        command = await _read_command(request, descriptor, conversation)
        if await authorize(request, task_id, command.model_dump()) is not True:
            raise HTTPException(status_code=403, detail="Interaction denied")
        try:
            async with SpooltailFeedbackSession(
                url, task_topic=task_topic, status_topic=status_topic, feedback_topic=feedback_topic
            ) as session:
                receipt = await session.send_feedback(task_id, command.model_dump(), feedback_id=command.interaction_id)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail="Invalid interaction command") from exc
        except SpooltailFeedbackError as exc:
            status = 422 if exc.status == 400 else exc.status
            raise HTTPException(status_code=status, detail="Interaction receipt unavailable") from exc
        return InteractionReceipt(
            task_id=task_id, interaction_id=command.interaction_id, status="received", offset=receipt.offset
        )
