from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from fastapi import HTTPException
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from .._portable_types import Backend
from .._portable_types import ConflictError as SubmissionConflict
from .contracts import _TASK_ID_PATTERN

if TYPE_CHECKING:
    from relayna_spooltail import SpooltailClient  # ty: ignore[unresolved-import]

_RFC3339 = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:[Zz]|[+-][0-9]{2}:[0-9]{2})"
)


class _TaskSubmission(BaseModel):
    model_config = ConfigDict(extra="forbid")

    task_id: str = Field(pattern=_TASK_ID_PATTERN)
    payload: dict[str, Any]
    created_at: AwareDatetime = Field(default_factory=lambda: datetime.now(UTC))
    service: str | None = None
    task_type: str | None = None
    correlation_id: str | None = None
    spec_version: Literal["1.0"] = "1.0"

    @field_validator("created_at", mode="before")
    @classmethod
    def parse_created_at(cls, value: Any) -> datetime:
        if not isinstance(value, str) or _RFC3339.fullmatch(value) is None:
            raise ValueError("created_at must be an RFC 3339 timestamp with a timezone")
        return datetime.fromisoformat(value.upper())


async def _publish_submission(
    client: SpooltailClient, topic: str, event: dict[str, Any], *, timestamp_supplied: bool
) -> None:
    from grpc import StatusCode  # ty: ignore[unresolved-import]
    from grpc.aio import AioRpcError  # ty: ignore[unresolved-import]
    from relayna_spooltail import ConflictError  # ty: ignore[unresolved-import]

    try:
        await _publish_once(client, topic, event, timestamp_supplied=timestamp_supplied, conflict=ConflictError)
    except ConflictError as exc:
        raise HTTPException(status_code=409, detail="Task ID already has a different submission") from exc
    except ValueError as exc:
        raise HTTPException(status_code=422, detail="Task payload must be valid JSON") from exc
    except AioRpcError as exc:
        if exc.code() == StatusCode.INVALID_ARGUMENT:
            raise HTTPException(status_code=422, detail="Spooltail rejected the task envelope") from exc
        raise HTTPException(status_code=503, detail="Spooltail could not confirm task submission") from exc


async def _publish_once(
    client: Backend | SpooltailClient,
    topic: str,
    event: dict[str, Any],
    *,
    timestamp_supplied: bool,
    conflict: type[Exception] = SubmissionConflict,
) -> None:
    try:
        await client.publish(topic, event)
        return
    except conflict:
        # The broker atomically chooses the first work event, including across API processes.
        committed = await client.latest(topic, event["task_id"])
        if committed is not None:
            candidate = event if timestamp_supplied else event | {"created_at": committed.event.get("created_at")}
            if json.dumps(candidate, sort_keys=True) == json.dumps(committed.event, sort_keys=True):
                return
        raise
