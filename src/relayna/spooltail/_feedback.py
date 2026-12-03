from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Literal, TypeGuard
from unicodedata import category

if TYPE_CHECKING:
    from relayna_spooltail import Delivery, Lease, SpooltailClient  # ty: ignore[unresolved-import]


@dataclass(frozen=True, slots=True)
class SpooltailFeedback:
    """A retained task update. Use its feedback ID as the resume checkpoint."""

    task_id: str
    feedback_id: str
    payload: dict[str, Any]


class _TaskFeedback:
    def __init__(self, client: SpooltailClient, topic: str | None, task_id: str) -> None:
        self._client = client
        self._topic = topic
        self._task_id = task_id
        self._subscription: AsyncGenerator[Delivery] | None = None
        self._read: asyncio.Future[Delivery] | None = None
        self._closed = False

    def require_active(self) -> None:
        if self._topic is None:
            raise RuntimeError("Spooltail feedback is disabled for this worker")
        if self._closed:
            raise RuntimeError("Spooltail feedback requires an active task attempt")

    async def history(self, *, after: str | None) -> list[SpooltailFeedback]:
        self.require_active()
        assert self._topic is not None
        records = await self._client.history(self._topic, self._task_id, after=after)
        self.require_active()
        return [self._decode(record.event, record.event.get("event_id")) for record in records]

    async def seal(self, lease: Lease | None, status_topic: str, *, after: str | None) -> str:
        self.require_active()
        if lease is None:
            raise RuntimeError("Sealing Spooltail feedback requires an active work lease")
        assert self._topic is not None
        finalization_id = await self._client.seal_feedback(lease, status_topic, self._topic, after=after)
        self.require_active()
        return finalization_id

    def iterate(self, *, after: str | None) -> AsyncGenerator[SpooltailFeedback]:
        self.require_active()
        return self._iterate(after)

    async def _iterate(self, after: str | None) -> AsyncGenerator[SpooltailFeedback]:
        self.require_active()
        if self._subscription is not None:
            raise RuntimeError("Only one feedback iterator can read an active task attempt")
        assert self._topic is not None
        subscription = self._client.subscribe(self._topic, self._task_id, after=after)
        self._subscription = subscription
        try:
            while not self._closed:
                # Own the in-flight read so the attempt can close even if a handler delegated iteration.
                self._read = asyncio.ensure_future(anext(subscription))
                try:
                    delivery = await self._read
                except StopAsyncIteration:
                    return
                except asyncio.CancelledError:
                    if self._closed:
                        return
                    raise
                finally:
                    self._read = None
                if not self._closed and delivery.kind == "status":
                    yield self._decode(delivery.data, delivery.event_id)
        finally:
            if not self._closed:
                await self._close_subscription()

    def _decode(self, event: dict[str, Any], feedback_id: object) -> SpooltailFeedback:
        payload = event.get("payload")
        if (
            not _is_feedback_id(feedback_id)
            or event.get("event_id") != feedback_id
            or event.get("task_id") != self._task_id
            or not isinstance(payload, dict)
        ):
            raise ValueError("Spooltail delivered an invalid task feedback record")
        return SpooltailFeedback(self._task_id, feedback_id, payload)

    async def close(self) -> None:
        self._closed = True
        if self._read is not None:
            self._read.cancel()
            await asyncio.gather(self._read, return_exceptions=True)
        await self._close_subscription()

    async def _close_subscription(self) -> None:
        subscription, self._subscription = self._subscription, None
        if subscription is not None:
            await subscription.aclose()


def _is_feedback_id(value: object) -> TypeGuard[str]:
    return (
        isinstance(value, str)
        and 1 <= len(value.encode()) <= 256
        and all(category(character) != "Cc" for character in value)
    )


def _feedback_outcome_meta(
    feedback_id: str,
    disposition: Literal["applied", "rejected"],
    *,
    revision: str | int | None,
    reason: str | None,
) -> dict[str, Any]:
    if not _is_feedback_id(feedback_id):
        raise ValueError("feedback_id must be 1–256 UTF-8 bytes without control characters")
    if disposition not in ("applied", "rejected"):
        raise ValueError("Feedback disposition must be applied or rejected")
    if revision is not None and (isinstance(revision, bool) or not isinstance(revision, str | int)):
        raise ValueError("Feedback revision must be a string or integer")
    if reason is not None and (not isinstance(reason, str) or len(reason) > 256):
        raise ValueError("Feedback reason must be a string of at most 256 characters")
    outcome: dict[str, str | int] = {"feedback_id": feedback_id, "disposition": disposition}
    if revision is not None:
        outcome["revision"] = revision
    if reason is not None:
        outcome["reason"] = reason
    return {"spooltail_feedback": outcome}
