"""Authorized external writes with a durable reservation before dispatch."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from types import TracebackType
from typing import Any, Literal, Never, Self
from uuid import uuid4

from pydantic import Field, model_validator

from .._portable_types import CursorGapError, FeedbackPendingError, MissingTaskError, SealedError, TransientError
from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor, InteractionMeta, InteractionRejected, TaskEnvelope
from ..service import Handler, RelaynaService, ServiceContext
from ..spooltail._interactions import _InteractionAuthorization
from ..spooltail.worker import _PortableConsumer
from ._base import BridgeFailure, require_deferral, task_arguments, validate_worker
from ._checkpoints import Checkpoint, CheckpointStore, Record, checkpoint_prefix, digest

_APPROVE = {
    "name": "approve",
    "title": "Approve",
    "input_schema": {"type": "object", "properties": {"approved": {"type": "boolean"}}, "required": ["approved"]},
}


def _now_ms() -> int:
    return time.time_ns() // 1_000_000


class _Effect(Record):
    state: Literal["pending", "reserved", "completed", "failed", "cancelled"]
    question_id: str | None = Field(default=None, pattern=r"^[a-f0-9]{32}$")
    announced: bool = False
    cursor: str | None = None
    decision: bool | None = None
    decision_id: str | None = None
    seal: str | None = None
    result: str | None = Field(default=None, min_length=1)
    failure: Literal["unauthorized", "approval_denied", "expired", "outcome_unknown"] | None = None

    @property
    def interaction_revision(self) -> int:
        # One review, including a denial. Checkpoint writes have their own counter.
        return int(self.decision is not None)

    @model_validator(mode="after")
    def validate_effect(self) -> Self:
        if (self.state == "completed") != (self.result is not None) or (self.state == "failed") != (
            self.failure is not None
        ):
            raise ValueError("Inconsistent effect outcome")
        if (self.decision is not None) != (self.decision_id is not None):
            raise ValueError("Missing decision identity")
        if self.question_id is None and (self.announced or self.cursor or self.decision_id or self.seal):
            raise ValueError("Unexpected approval")
        if self.decision is not None and (not self.decision_id or not self.cursor or not self.announced):
            raise ValueError("Incomplete approval history")
        if self.question_id is not None and self.state in ("reserved", "completed"):
            if self.decision is not True or not self.cursor or not self.seal:
                raise ValueError("Missing approval or seal")
        return self


class _EffectService(RelaynaService):
    reserve_cancel: Callable[[str], Awaitable[None]]
    recover_revision: Callable[[str], Awaitable[int]] | None = None

    def _consumer(self, handler: Handler) -> _PortableConsumer:
        consumer = super()._consumer(handler)
        consumer._recover_revision = self.recover_revision
        return consumer

    async def _cancel(self, task_id: str) -> None:
        # This compare-and-set and the worker's reservation are mutually exclusive.
        try:
            await self.reserve_cancel(task_id)
        except BridgeFailure as exc:
            if exc.code == "checkpoint_unavailable":
                raise TransientError from None
            raise SealedError from None
        # RabbitMQ may already have closed control admission. A worker
        # losing the CAS still observes the durable cancellation.
        with suppress(SealedError):
            await super()._cancel(task_id)


class EffectBridge:
    """Expose a single explicitly authorized external operation through a portable service."""

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        deployment: str,
        operation_version: str,
        checkpoints: CheckpointStore,
        side_effects: Literal["external"],
        authorize: Callable[[str, dict[str, Any]], Awaitable[bool]],
        dispatch: Callable[[dict[str, Any], str], Awaitable[str]],
        approval_prompt: str | None,
        authorize_interaction: _InteractionAuthorization | None = None,
        idempotent: bool = False,
        approval_check_ms: int = 1000,
        deadline_seconds: int = 3600,
        timeout_seconds: float = 60,
        max_result_bytes: int = 65_536,
        backend: str | None = None,
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        if side_effects != "external" or type(idempotent) is not bool:
            raise ValueError("Declare external effects and a boolean idempotency guarantee")
        if not callable(authorize) or not callable(dispatch):
            raise ValueError("Provide an authorization policy and a dispatch callback")
        if approval_prompt is not None and (
            not isinstance(approval_prompt, str) or not approval_prompt.strip() or len(approval_prompt) > 4096
        ):
            raise ValueError("Provide a public approval prompt or explicitly select None")
        if type(approval_check_ms) is not int or not 1 <= approval_check_ms <= 3_600_000:
            raise ValueError("Invalid approval check interval")
        if type(deadline_seconds) is not int or not 1 <= deadline_seconds <= 31_536_000:
            raise ValueError("Invalid effect deadline")
        if type(max_result_bytes) is not int or not 1 <= max_result_bytes <= 131_072:
            raise ValueError("Invalid result size limit")
        validate_worker(timeout_seconds, lease_ms, retry_policy)
        self._prefix = checkpoint_prefix(checkpoints, deployment, name, operation_version)
        self._store = checkpoints
        self._version = operation_version
        self._prompt = approval_prompt
        self._interval = approval_check_ms
        self._deadline_ms = deadline_seconds * 1000
        self._timeout = timeout_seconds
        self._limit = max_result_bytes
        self._authorize = authorize
        self._dispatch = dispatch
        self._idempotent = idempotent
        self._open = False
        spec = InteractionDescriptor.model_validate(descriptor)
        if spec.actions:
            raise ValueError("EffectBridge supplies the approval action")
        gated = approval_prompt is not None
        self.service = _EffectService(
            name=name,
            descriptor=spec.model_dump() | {"actions": [_APPROVE] if gated else []},
            side_effects="external",
            mode="interactive" if gated else "standard",
            backend=backend,
            authorize_interaction=authorize_interaction,
            cancellation=True,
            retry_policy=retry_policy,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )
        self.service.reserve_cancel = self._cancel
        if gated:
            self.service.recover_revision = self._recover_revision

    async def __aenter__(self) -> Self:
        if self._open:
            raise RuntimeError("Bridge already open")
        if self._prompt is not None:
            require_deferral(self.service)
        self._open = True
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self._open = False

    def _initial(self, checkpoint: Checkpoint, task: TaskEnvelope) -> _Effect:
        return _Effect(
            version="1",
            revision=1,
            operation_version=self._version,
            fingerprint=digest([task.payload, self._prompt, self._idempotent]),
            request_key=digest(["effect", checkpoint.key, self._version]),
            state="pending",
            question_id=uuid4().hex if self._prompt is not None else None,
            deadline_ms=_now_ms() + self._deadline_ms,
        )

    async def _recover_revision(self, task_id: str) -> int:
        # A decision may be durable even when the worker never published feedback.
        with suppress(BridgeFailure):
            record = await Checkpoint(self._store, self._prefix + task_id).load(_Effect)
            if record is not None:
                return record.interaction_revision
        latest = await self.service.latest(task_id)
        if latest is None:
            return 0
        return latest.event.get("meta", {}).get("interaction", {}).get("revision", 0)

    async def _cancel(self, task_id: str) -> None:
        checkpoint = Checkpoint(self._store, self._prefix + task_id)
        record = await checkpoint.load(_Effect)
        if record is None:
            task = await self.service._client().latest(f"{self.service.name}.tasks", task_id)
            if task is None:
                raise MissingTaskError
            record = self._initial(checkpoint, TaskEnvelope.model_validate(task.event))
        if record.state == "cancelled":
            return
        if record.state != "pending":
            raise SealedError
        await checkpoint.save(record, state="cancelled")

    async def handle(self, task: TaskEnvelope, context: ServiceContext) -> None:
        if not self._open:
            raise RuntimeError("Open EffectBridge before running the worker")
        cp = Checkpoint(self._store, self._prefix + task.task_id)
        try:
            args = task_arguments(self.service, task)
            initial = self._initial(cp, task)
        except ValueError:
            await context.publish_status(status="failed", meta={"bridge": {"code": "invalid_input"}})
            return
        try:
            try:
                await self._advance(cp, initial, task.task_id, args, context)
            except BridgeFailure as exc:
                if exc.code != "checkpoint_conflict":
                    raise
                # Cancellation can win even after the broker seals feedback.
                current = await cp.load(_Effect)
                if current is None or current.state != "cancelled":
                    raise
                await context.publish_status(status="cancelled")
            return
        except CursorGapError:
            code = "feedback_gap"
        except BridgeFailure as exc:
            if exc.retryable and context.retry_attempt < context.max_retries:
                raise
            code = exc.code
        await context.publish_status(status="failed", meta={"bridge": {"code": code}})

    async def _advance(
        self, cp: Checkpoint, initial: _Effect, task_id: str, args: dict[str, Any], ctx: ServiceContext
    ) -> None:
        record = await cp.load(_Effect)
        if record is None:
            # Absence on a repeated delivery cannot prove the write never ran.
            if ctx.redelivered:
                raise BridgeFailure("outcome_unknown")
            record = await cp.save(initial)
        elif (
            record.operation_version != initial.operation_version
            or record.request_key != initial.request_key
            or record.fingerprint != initial.fingerprint
            or (record.question_id is None) != (self._prompt is None)
            or (record.result and len(record.result.encode()) > self._limit)
        ):
            raise BridgeFailure("checkpoint_mismatch")

        if self._prompt is not None:
            # A new lease may resume after the decision, even before feedback was published.
            ctx._interaction_revision = record.interaction_revision
        if record.state == "cancelled":
            await ctx.publish_status(status="cancelled")
            return
        if record.state == "failed":
            raise BridgeFailure(str(record.failure))
        if record.state == "completed":
            if record.seal and await ctx.seal_feedback(after=record.cursor) != record.seal:
                raise BridgeFailure("checkpoint_mismatch")
            await ctx.publish_status(status="completed", result={"text": record.result})
            return
        if record.state == "reserved" and not self._idempotent:
            raise BridgeFailure("outcome_unknown")
        if _now_ms() >= record.deadline_ms:
            await self._fail(cp, record, "expired")
        if self._prompt is not None and record.state == "pending":
            reviewed = await self._review(cp, record, ctx, self._prompt)
            if reviewed is None:
                return
            record = reviewed
        try:
            async with asyncio.timeout(self._timeout):
                allowed = await self._authorize(task_id, args.copy())
        except Exception:
            allowed = False
        if allowed is not True:
            await self._fail(cp, record, "unauthorized")

        seal = None
        if self._prompt is not None:
            try:
                seal = await ctx.seal_feedback(after=record.cursor)
            except FeedbackPendingError:
                await ctx.defer(delay_ms=1)
                return
            if record.seal and seal != record.seal:
                raise BridgeFailure("checkpoint_mismatch")

        await ctx.publish_status(status="running", meta={"bridge": {"phase": "dispatching"}})
        if _now_ms() >= record.deadline_ms:
            await self._fail(cp, record, "expired")
        record = await cp.save(record, state="reserved", seal=seal)
        await self._send(cp, record, args, ctx)

    async def _fail(self, cp: Checkpoint, record: _Effect, code: str) -> Never:
        if record.state == "reserved":
            code = "outcome_unknown"
        await cp.save(record, state="failed", failure=code)
        raise BridgeFailure(code)

    async def _review(self, cp: Checkpoint, record: _Effect, ctx: ServiceContext, prompt: str) -> _Effect | None:
        state = InteractionMeta.model_validate(
            {
                "revision": 0,
                "allowed_actions": ["approve"],
                "question": {
                    "id": record.question_id,
                    "prompt": prompt,
                    "expires_at": datetime.fromtimestamp(record.deadline_ms / 1000, UTC),
                },
            }
        )
        if not record.announced:
            await ctx.publish_interaction(status="waiting_for_approval", state=state)
            record = await cp.save(record, announced=True)
        for update in await ctx.feedback_history(after=record.cursor):
            try:
                command = ctx.validate_interaction(update, descriptor=self.service.descriptor, state=state)
                if command.expected_revision != 0:
                    raise InteractionRejected("revision_required")
                approved = command.input["approved"]
                if record.decision is not None and (approved or not record.decision):
                    raise InteractionRejected("already_decided")
            except InteractionRejected as exc:
                record = await cp.save(record, cursor=update.feedback_id)
                await ctx.publish_interaction_decision(
                    update, disposition="rejected", revision=record.interaction_revision, reason=exc.reason
                )
            else:
                # A refusal received before the seal vetoes a prior approval.
                record = await cp.save(
                    record, cursor=update.feedback_id, decision_id=update.feedback_id, decision=approved
                )
                ctx._interaction_revision = record.interaction_revision
                await ctx.publish_interaction_decision(
                    update, disposition="applied", revision=record.interaction_revision
                )
        if record.decision is False:
            await self._fail(cp, record, "approval_denied")
        if record.decision is None:
            await ctx.defer(delay_ms=max(1, min(self._interval, record.deadline_ms - _now_ms())))
            return None
        return record

    async def _send(self, cp: Checkpoint, record: _Effect, args: dict[str, Any], ctx: ServiceContext) -> None:
        remaining = (record.deadline_ms - _now_ms()) / 1000
        if remaining <= 0:
            await self._fail(cp, record, "expired")
        try:
            async with asyncio.timeout(min(self._timeout, remaining)):
                text = await self._dispatch(args, record.request_key)
        except Exception:
            if self._idempotent and ctx.retry_attempt < ctx.max_retries:
                raise BridgeFailure("upstream_unavailable", retryable=True) from None
            text = None
        try:
            if not isinstance(text, str) or not text or len(text.encode()) > self._limit:
                await self._fail(cp, record, "outcome_unknown")
            await cp.save(record, state="completed", result=text)
        except (ValueError, BridgeFailure):
            # Even a lost response to a checkpoint write is ambiguous.
            raise BridgeFailure("outcome_unknown") from None
        await ctx.publish_status(status="completed", result={"text": text})
