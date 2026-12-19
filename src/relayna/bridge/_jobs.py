"""Run one short step of a durable read-only upstream job per delivery."""

from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from types import TracebackType
from typing import Any, Literal, Self

from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor, TaskEnvelope
from ..service import ServiceContext
from ._base import BridgeFailure, ReadService
from ._checkpoints import Checkpoint, CheckpointStore, JobRecord, digest


@dataclass(frozen=True)
class JobPending:
    """The job is still running. Only report a percentage observed upstream."""

    progress: int | None = None

    def __post_init__(self) -> None:
        if self.progress is not None and (type(self.progress) is not int or not 0 <= self.progress <= 100):
            raise ValueError("Progress must be an integer percentage")


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


class JobBridge(ReadService):
    """Wrap a submit-and-poll API. Callbacks run in the worker and own their connections."""

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        side_effects: Literal["read_only"],
        deployment: str,
        operation_version: str,
        checkpoints: CheckpointStore,
        submit: Callable[[dict[str, Any], str], Awaitable[str]],
        poll: Callable[[str], Awaitable[str | JobPending]],
        idempotent_submit: bool = False,
        reconcile: Callable[[str], Awaitable[str | None]] | None = None,
        poll_interval_ms: int = 5000,
        max_polls: int = 120,
        timeout_seconds: float = 900,
        max_result_bytes: int = 65_536,
        backend: str | None = None,
        cancellation: bool = False,
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        if not all(
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,63}", value) for value in (deployment, operation_version)
        ):
            raise ValueError("Invalid deployment or operation version")
        if not isinstance(checkpoints, CheckpointStore) or not callable(submit) or not callable(poll):
            raise ValueError("Provide a checkpoint store and submit and poll callbacks")
        if type(idempotent_submit) is not bool or (not idempotent_submit and not callable(reconcile)):
            raise ValueError("Require upstream idempotency or reconciliation by request key")
        if reconcile is not None and not callable(reconcile):
            raise ValueError("Invalid reconciliation callback")
        if type(poll_interval_ms) is not int or not 1 <= poll_interval_ms <= 3_600_000:
            raise ValueError("poll_interval_ms must be in 1..3600000")
        if type(max_polls) is not int or not 1 <= max_polls <= 100_000:
            raise ValueError("max_polls must be in 1..100000")
        if type(max_result_bytes) is not int or not 1 <= max_result_bytes <= 131_072:
            raise ValueError("max_result_bytes must be in 1..131072")
        super().__init__(
            name=name,
            descriptor=descriptor,
            side_effects=side_effects,
            backend=backend,
            cancellation=cancellation,
            retry_policy=retry_policy,
            timeout_seconds=timeout_seconds,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )
        if not 0.001 <= self._timeout <= 31_536_000:
            raise ValueError("Job timeout must be between one millisecond and 365 days")
        self._prefix = f"relayna:bridge:{deployment}:{name}:"
        self._version = operation_version
        self._store = checkpoints
        self._submit = submit
        self._poll = poll
        self._reconcile = reconcile
        self._interval = poll_interval_ms
        self._max_polls = max_polls
        self._limit = max_result_bytes
        self._open = False

    async def __aenter__(self) -> Self:
        if self._open:
            raise RuntimeError("Bridge already open")
        if self.service.profile.backend == "spooltail":
            import relayna_spooltail as native  # ty: ignore[unresolved-import]

            if not hasattr(native.SettlementAction, "DEFER") or not hasattr(native.Lease, "deferrals"):
                raise RuntimeError("JobBridge requires a Spooltail broker and client with DEFER (0.1.0)")
        self._open = True
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._open = False

    async def handle(self, task: TaskEnvelope, context: ServiceContext) -> None:
        if not self._open:
            raise RuntimeError("Open JobBridge before running the worker")
        try:
            arguments = self._arguments(task)
            fingerprint = digest(task.payload)
        except ValueError:
            await context.publish_status(status="failed", meta={"bridge": {"code": "invalid_input"}})
            return

        try:
            await self._advance(Checkpoint(self._store, self._prefix + task.task_id), fingerprint, arguments, context)
            return
        except BridgeFailure as exc:
            code, retryable = exc.code, exc.retryable
        if retryable and context.retry_attempt < context.max_retries:
            raise BridgeFailure(code, retryable=True)
        await context.publish_status(status="failed", meta={"bridge": {"code": code}})

    async def _advance(
        self, checkpoint: Checkpoint, fingerprint: str, arguments: dict[str, Any], context: ServiceContext
    ) -> None:
        record = await checkpoint.load()
        key = digest([checkpoint.key, self._version])
        if record is None:
            if context.deferrals or (context.redelivered and self._reconcile is not None):
                # Every voluntary release requires a checkpoint. Never repeat
                # a lookup-only submission if the original intent disappeared.
                raise BridgeFailure("checkpoint_missing")
            record = JobRecord(
                version="1",
                operation_version=self._version,
                fingerprint=fingerprint,
                request_key=key,
                deadline_ms=_now_ms() + int(self._timeout * 1000),
                revision=1,
                state="ready",
            )
        elif (record.operation_version, record.fingerprint, record.request_key) != (self._version, fingerprint, key):
            raise BridgeFailure("checkpoint_mismatch")
        elif record.result and len(record.result.encode()) > self._limit:
            raise BridgeFailure("checkpoint_mismatch")

        if record.state not in ("completed", "failed"):
            # Ping has no capability flags. A counted deferral confirms the
            # broker supports delayed redelivery before we call the upstream.
            if self.service.profile.backend == "spooltail" and context.deferrals == 0:
                if record.state == "ready":
                    await checkpoint.save(record)
                await context.defer(delay_ms=1)
                return
            now = _now_ms()
            if now >= record.deadline_ms:
                record = await checkpoint.save(
                    record, state="failed", failure="outcome_unknown" if record.state == "intent" else "timeout"
                )
            elif record.polls >= self._max_polls:
                record = await checkpoint.save(record, state="failed", failure="poll_limit")
            elif now >= record.next_poll_ms:
                record = await self._step(checkpoint, record, arguments, context)

        if record.state == "completed":
            await context.publish_status(status="completed", result={"text": record.result})
        elif record.state == "failed":
            await context.publish_status(status="failed", meta={"bridge": {"code": record.failure}})
        else:
            await context.defer(delay_ms=max(1, min(self._interval, record.next_poll_ms - _now_ms())))

    async def _step(
        self, checkpoint: Checkpoint, record: JobRecord, arguments: dict[str, Any], context: ServiceContext
    ) -> JobRecord:
        # Reserve the attempt before I/O, including a poll lost to worker death.
        submitting = record.state in ("ready", "intent")
        lookup = self._reconcile if record.state == "intent" else None
        if submitting:
            record = await checkpoint.save(record, state="intent")
            phase = "reconciling" if lookup is not None else "submitting"
        else:
            record = await checkpoint.save(
                record, polls=record.polls + 1, next_poll_ms=min(record.deadline_ms, _now_ms() + self._interval)
            )
            phase = "polling"
        await context.publish_status(status="running", meta={"bridge": {"phase": phase}})
        remaining = record.deadline_ms - _now_ms()
        if remaining <= 0:
            return await checkpoint.save(record, state="failed", failure="timeout")
        try:
            async with asyncio.timeout(remaining / 1000):
                if record.job_id is not None:
                    reply = await self._poll(record.job_id)
                elif lookup is not None:
                    reply = await lookup(record.request_key)
                else:
                    reply = await self._submit(arguments, record.request_key)
        except Exception:
            # Upstream exceptions can contain credentials and private handles.
            if _now_ms() < record.deadline_ms and context.retry_attempt < context.max_retries:
                raise BridgeFailure("upstream_unavailable", retryable=True) from None
            code = "timeout" if _now_ms() >= record.deadline_ms else "upstream_unavailable"
            return await checkpoint.save(record, state="failed", failure="outcome_unknown" if submitting else code)
        if _now_ms() >= record.deadline_ms:
            return await checkpoint.save(record, state="failed", failure="outcome_unknown" if submitting else "timeout")

        next_poll = min(record.deadline_ms, _now_ms() + self._interval)
        if submitting:
            if not isinstance(reply, str) or not reply or len(reply) > 1024 or not reply.isprintable():
                return await checkpoint.save(record, state="failed", failure="outcome_unknown")
            return await checkpoint.save(record, state="polling", job_id=reply, next_poll_ms=next_poll)
        if isinstance(reply, JobPending):
            if record.polls >= self._max_polls:
                return await checkpoint.save(record, state="failed", failure="poll_limit")
            saved = await checkpoint.save(record, next_poll_ms=next_poll, progress=reply.progress)
            if reply.progress is not None:
                await context.publish_status(
                    status="running", meta={"bridge": {"phase": "waiting", "progress": reply.progress}}
                )
            return saved
        try:
            if not isinstance(reply, str) or not reply:
                raise ValueError
            size = len(reply.encode())
        except ValueError:
            return await checkpoint.save(record, state="failed", failure="invalid_response")
        if size > self._limit:
            return await checkpoint.save(record, state="failed", failure="response_too_large")
        return await checkpoint.save(record, state="completed", result=reply)
