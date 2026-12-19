"""Private, versioned Bridge records. Only public results belong in task history."""

from __future__ import annotations

import hashlib
import json
import re
from typing import Any, Literal, Protocol, Self, runtime_checkable

from pydantic import BaseModel, ConfigDict, Field, model_validator
from redis.asyncio import Redis

from ._base import BridgeFailure


@runtime_checkable
class CheckpointStore(Protocol):
    """Share durable, non-expiring opaque strings among all workers."""

    async def read(self, key: str) -> str | None:
        """Read the current value or None for a previously unseen key."""
        ...

    async def compare_and_set(self, key: str, expected: str | None, value: str) -> bool:
        """Atomically replace an exact match. None requires the key to be absent."""
        ...


_CAS = """
local old = redis.call('GET', KEYS[1])
if (ARGV[1] == 'create' and not old) or (ARGV[1] == 'replace' and old == ARGV[2]) then
    redis.call('SET', KEYS[1], ARGV[3])
    return 1
end
return 0
"""


class RedisCheckpointStore:
    """Use an application-owned async Redis client with persistence and no eviction."""

    def __init__(self, client: Redis):
        self._client = client
        self._cas = client.register_script(_CAS)

    async def read(self, key: str) -> str | None:
        value = await self._client.get(key)
        return value.decode() if isinstance(value, bytes) else value

    async def compare_and_set(self, key: str, expected: str | None, value: str) -> bool:
        mode = "create" if expected is None else "replace"
        return bool(await self._cas(keys=[key], args=[mode, expected or "", value]))


def digest(value: Any) -> str:
    data = json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()
    return hashlib.sha256(data).hexdigest()


def checkpoint_prefix(store: CheckpointStore, deployment: str, name: str, operation_version: str) -> str:
    if not all(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value) for value in (deployment, operation_version)):
        raise ValueError("Invalid deployment or operation version")
    if not isinstance(store, CheckpointStore):
        raise ValueError("Provide a checkpoint store")
    return f"relayna:bridge:{deployment}:{name}:"


class Record(BaseModel):
    """Common identity of a durable operation. Keep the v1 job representation intact."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)
    version: Literal["1"]
    operation_version: str
    fingerprint: str
    request_key: str
    deadline_ms: int = Field(gt=0)
    revision: int = Field(ge=1)


class JobRecord(Record):
    state: Literal["ready", "intent", "polling", "completed", "failed"]
    job_id: str | None = Field(default=None, min_length=1, max_length=1024)
    polls: int = Field(default=0, ge=0)
    next_poll_ms: int = Field(default=0, ge=0)
    progress: int | None = Field(default=None, ge=0, le=100)
    result: str | None = Field(default=None, min_length=1)
    failure: (
        Literal[
            "outcome_unknown", "timeout", "poll_limit", "invalid_response", "response_too_large", "upstream_unavailable"
        ]
        | None
    ) = None

    @model_validator(mode="after")
    def valid_state(self) -> Self:
        if (self.state == "failed") != (self.failure is not None) or (self.state == "completed") != (
            self.result is not None
        ):
            raise ValueError("Inconsistent terminal record")
        if self.state in ("polling", "completed") and not self.job_id:
            raise ValueError("Missing job handle")
        if self.state in ("ready", "intent") and (
            self.job_id or self.polls or self.next_poll_ms or self.progress is not None
        ):
            raise ValueError("Inconsistent submission intent")
        if self.result and len(self.result.encode()) > 131_072:
            raise ValueError("Result exceeds storage limit")
        return self


class Checkpoint:
    """A single delivery's view. Compare the entire record to fence stale writes."""

    def __init__(self, store: CheckpointStore, key: str):
        self.store = store
        self.key = key
        self._raw: str | None = None

    async def load[T: Record](self, model: type[T]) -> T | None:
        try:
            self._raw = await self.store.read(self.key)
        except Exception:
            raise BridgeFailure("checkpoint_unavailable", retryable=True) from None
        if self._raw is None:
            return None
        try:
            return model.model_validate_json(self._raw)
        except ValueError:
            raise BridgeFailure("checkpoint_mismatch") from None

    async def save[T: Record](self, record: T, **changes: Any) -> T:
        updated = type(record).model_validate(
            record.model_dump() | changes | {"revision": record.revision + 1 if self._raw is not None else 1}
        )
        raw = updated.model_dump_json()
        try:
            saved = await self.store.compare_and_set(self.key, self._raw, raw)
        except Exception:
            raise BridgeFailure("checkpoint_unavailable", retryable=True) from None
        if not saved:
            raise BridgeFailure("checkpoint_conflict", retryable=True)
        self._raw = raw
        return updated
