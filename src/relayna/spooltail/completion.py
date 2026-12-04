"""Await terminal status through a native Spooltail subscription."""

from __future__ import annotations

import asyncio
from contextlib import aclosing
from typing import TYPE_CHECKING, Any

from ..contracts import StatusEventEnvelope
from ._rpc import _is_transient

if TYPE_CHECKING:
    from relayna_spooltail import SpooltailClient  # ty: ignore[unresolved-import]


async def wait_for_spooltail_task(
    client: SpooltailClient,
    status_topic: str,
    task_id: str,
    *,
    after: str | None = None,
    max_retries: int = 2,
) -> StatusEventEnvelope:
    """Return the completed, failed, or cancelled status for one task.

    Resume after the given event ID and reconnect from the last status read.
    An unavailable cursor raises the native client's ``CursorGapError``.
    Cancel and await this coroutine to close a superseded child's subscription.
    Use ``asyncio.timeout`` to bound the overall wait if needed.
    """
    if type(max_retries) is not int or max_retries < 0:
        raise ValueError("max_retries must be a nonnegative integer")

    from relayna_spooltail import SubscriptionError  # ty: ignore[unresolved-import]

    retries_left = max_retries
    while True:
        try:
            latest = await client.latest(status_topic, task_id)
            # An exclusive cursor at completion has no subsequent delivery. An
            # older cursor still goes through replay so gaps remain explicit.
            if latest is not None and (after is None or latest.event_id == after):
                if terminal := _terminal_status(task_id, latest.event):
                    return terminal
            async with aclosing(client.subscribe(status_topic, task_id, after=after)) as deliveries:
                async for delivery in deliveries:
                    if delivery.kind != "status":
                        continue
                    if terminal := _terminal_status(task_id, delivery.data):
                        return terminal
                    if delivery.event_id is not None:
                        after = delivery.event_id
        except Exception as exc:
            if not _is_transient(exc) or retries_left == 0:
                raise
        else:
            if retries_left == 0:
                raise SubscriptionError(f"Spooltail subscription ended before task {task_id!r} was terminal")
        retries_left -= 1
        await asyncio.sleep(0.1)


def _terminal_status(task_id: str, data: dict[str, Any]) -> StatusEventEnvelope | None:
    if data.get("task_id") != task_id:
        raise ValueError("Spooltail delivered a status for a different task")
    if str(data.get("status")).lower() in {"completed", "failed", "cancelled"}:
        return StatusEventEnvelope.model_validate(data)
    return None
