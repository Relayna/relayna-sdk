"""Shared settlement operations and transport errors for portable services."""

from collections.abc import AsyncGenerator, Sequence
from enum import StrEnum
from typing import Any, Protocol


class Action(StrEnum):
    RENEW = "renew"
    DEFER = "defer"
    RETRY = "retry"
    DEAD_LETTER = "dead_letter"


class StaleLeaseError(RuntimeError):
    """Another worker owns this task."""


class ConflictError(RuntimeError):
    """An idempotency key is already associated with different content."""


class FeedbackPendingError(RuntimeError):
    """Read and process pending feedback before trying to seal again."""


class CursorGapError(RuntimeError):
    def __init__(self, earliest_event_id: str | None):
        self.earliest_event_id = earliest_event_id
        super().__init__("Requested cursor is outside retained history")


class SubscriptionError(RuntimeError):
    """The event subscription failed."""


class MissingTaskError(RuntimeError):
    """No such task."""


class SealedError(RuntimeError):
    """The task no longer accepts input."""


class TransientError(RuntimeError):
    """Temporary transport failure."""


class Record(Protocol):
    @property
    def event(self) -> dict[str, Any]: ...


class Lease(Protocol):
    @property
    def record(self) -> Record: ...

    @property
    def generation(self) -> int: ...


class Delivery(Protocol):
    @property
    def kind(self) -> str: ...

    @property
    def event_id(self) -> str | None: ...

    @property
    def data(self) -> dict[str, Any]: ...


class Backend[LeaseT: Lease](Protocol):
    """Each implementation owns its lease tokens, acknowledgments and replay cursors."""

    async def ping(self) -> None: ...
    async def claim(self, topic: str, group: str, *, lease_ms: int, wait_ms: int = 0) -> LeaseT | None: ...
    async def settle(self, lease: LeaseT, action: Action, *, delay_ms: int = 0) -> None: ...
    async def abandon(self, lease: LeaseT) -> None: ...
    async def publish(self, topic: str, event: dict[str, Any], *, lease: LeaseT | None = None) -> int: ...
    async def complete(
        self, lease: LeaseT, status_topic: str, event: dict[str, Any], *, finalization_id: str | None = None
    ) -> object: ...
    async def latest(self, topic: str, task_id: str) -> Record | None: ...
    async def history(self, topic: str, task_id: str, *, after: str | None = None) -> Sequence[Record]: ...
    def subscribe(self, topic: str, task_id: str, *, after: str | None = None) -> AsyncGenerator[Delivery]: ...
    async def send_feedback(self, task_id: str, payload: dict[str, Any], *, feedback_id: str) -> int: ...
    async def seal_feedback(
        self, lease: LeaseT, status_topic: str, feedback_topic: str, *, after: str | None
    ) -> str: ...
