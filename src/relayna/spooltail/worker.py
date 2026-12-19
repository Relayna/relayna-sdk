from __future__ import annotations

import asyncio
import logging
from collections.abc import AsyncGenerator, Awaitable, Callable
from contextlib import aclosing
from dataclasses import dataclass
from hashlib import sha256
from math import isfinite
from typing import TYPE_CHECKING, Any, Literal, cast
from uuid import uuid4

from .. import _portable_types as shared
from ..contracts import (
    ConversationDescriptor,
    ConversationMeta,
    ConversationSnapshot,
    InteractionCommand,
    InteractionDescriptor,
    InteractionMeta,
    InteractionRejected,
    RevisionUsage,
    StatusEventEnvelope,
    TaskEnvelope,
)
from ._feedback import SpooltailFeedback, _feedback_outcome_meta, _TaskFeedback
from ._process import _PROCESS_STATUS_META, SpooltailProcessProfile, _ProcessStopUnconfirmed
from ._rpc import _is_transient
from .contracts import SpooltailCancellationMode
from .profiles import SpooltailCellProfile

if TYPE_CHECKING:
    from relayna_spooltail import Lease, SpooltailClient  # ty: ignore[unresolved-import]

    from ..consumer import RetryPolicy

logger = logging.getLogger(__name__)


_InteractionStatus = Literal[
    "running",
    "waiting_for_input",
    "waiting_for_approval",
    "paused",
    "revising",
    "feedback",
    "finalizing",
    "completed",
    "failed",
    "cancelled",
]


class _SpooltailStatusEvent(StatusEventEnvelope):
    attempt_id: str


@dataclass(frozen=True)
class _Deferred:
    delay_ms: int


class SpooltailTaskContext:
    """Context for a leased task. Terminal status is committed after the handler returns."""

    def __init__(
        self,
        client: SpooltailClient | shared.Backend,
        status_topic: str,
        task: TaskEnvelope,
        *,
        generation: int,
        max_retries: int,
        deferrals: int = 0,
        cancellation_enabled: bool = False,
        feedback_topic: str | None = None,
    ) -> None:
        self._portable = False
        self._client = client
        self._status_topic = status_topic
        self._task_id = task.task_id
        self._service = task.service
        self._terminal: StatusEventEnvelope | None = None
        self._lease: Lease | None = None
        self._deferred: _Deferred | None = None
        self._interactive = False
        self._interaction_revision: int | None = None
        self._partial_cursor = (0, -1)
        self._snapshots: dict[int, tuple[bytes, int | None, str | None, RevisionUsage | None]] = {}
        self._finalization_id: str | None = None
        self._cancellation_enabled = cancellation_enabled
        self._execution_meta: dict[str, Any] = {}
        self._process_cancellation: tuple[SpooltailCancellationMode, float] | None = None
        self._feedback = _TaskFeedback(client, feedback_topic, task.task_id)
        self.attempt_id = uuid4().hex
        self.correlation_id = task.correlation_id or task.task_id
        self.redelivered = generation > 1
        # Retries and voluntary deferrals advance generation twice, lease expiry once.
        self.deferrals = deferrals
        self.retry_attempt = max(0, (generation - 1) // 2 - deferrals)
        self.max_retries = max_retries

    async def defer(self, *, delay_ms: int = 1000) -> None:
        """Request another claim after a delay. Persist a checkpoint first and return immediately."""
        if type(delay_ms) is not int or not 1 <= delay_ms <= 3_600_000:
            raise ValueError("delay_ms must be an integer in 1..3600000")
        if self._lease is None:
            raise RuntimeError("Deferral requires an active work lease")
        if self._deferred is not None or self._terminal is not None or self._finalization_id is not None:
            raise RuntimeError("Cannot defer a deferred, terminal or sealed task")
        self._deferred = _Deferred(delay_ms)

    async def feedback_history(self, *, after: str | None = None) -> list[SpooltailFeedback]:
        """Read one retained feedback page for the active attempt after an exclusive cursor."""
        return await self._feedback.history(after=after)

    def feedback(self, *, after: str | None = None) -> AsyncGenerator[SpooltailFeedback]:
        """Replay and follow feedback for the active attempt after an optional checkpoint."""
        return self._feedback.iterate(after=after)

    async def run_with_feedback[T](
        self,
        work: Callable[[], Awaitable[T]],
        *,
        on_feedback: Callable[[SpooltailFeedback], Awaitable[bool]],
        after: str | None = None,
    ) -> T | None:
        """Follow retained and live feedback until work finishes or a callback supersedes it.

        Return True from the callback to cancel work and discard its result. Persist
        decisions in the callback. Drain any later arrivals before sealing feedback.
        """
        self._feedback.require_active()
        self._interactive = True
        return await self._feedback.run(work, on_feedback, after)

    def register_downstream(
        self, target: asyncio.Task[Any] | Callable[[], Awaitable[None] | None]
    ) -> Callable[[], None]:
        """Bind a child task or cancellation callback to the current feedback run.

        Call the returned function to detach. Outstanding child tasks are always
        cancelled and joined at scope exit. Callbacks run only on interruption.
        """
        return self._feedback.register(target)

    async def stream_with_feedback[T](
        self,
        source: Callable[[], AsyncGenerator[T]],
        *,
        on_chunk: Callable[[T], Awaitable[None]],
        on_feedback: Callable[[SpooltailFeedback], Awaitable[bool]],
        after: str | None = None,
    ) -> bool:
        """Consume a closable stream until exhaustion (True) or supersession (False).

        Process one chunk at a time. An accepted control interrupts even a
        blocked read or callback. Drain later feedback before committing.
        """
        resume = asyncio.Event()
        resume.set()

        async def consume() -> bool:
            # Keep the provider's context managers in one task through aclose.
            consumer = asyncio.current_task()
            assert consumer is not None
            async with aclosing(source()) as stream:
                async for chunk in stream:
                    # Even an already buffered source must yield to the control reader.
                    await asyncio.sleep(0)
                    # Some providers flush a buffered chunk while handling cancellation.
                    if consumer.cancelling():
                        raise asyncio.CancelledError
                    await resume.wait()
                    await on_chunk(chunk)
            return True

        async def decide(update: SpooltailFeedback) -> bool:
            resume.clear()
            if await on_feedback(update):
                return True
            resume.set()
            return False

        return await self.run_with_feedback(consume, on_feedback=decide, after=after) is True

    async def seal_feedback(self, *, after: str | None = None) -> str:
        """Close feedback admission at the last resolved ID and return the durable finalization ID.

        Pass None when no feedback has been resolved. If the native client raises
        FeedbackPendingError, resolve the newer feedback before retrying.
        """
        if self._deferred is not None:
            raise RuntimeError("Cannot seal a deferred task")
        finalization_id = await self._feedback.seal(self._lease, self._status_topic, after=after)
        self._finalization_id = finalization_id
        return finalization_id

    async def publish_feedback_outcome(
        self,
        feedback_id: str,
        disposition: Literal["applied", "rejected"],
        *,
        revision: str | int | None = None,
        reason: str | None = None,
    ) -> None:
        """Publish a nonterminal feedback outcome to the task's usual status feed."""
        self._feedback.require_active()
        await self.publish_status(
            status="feedback", meta=_feedback_outcome_meta(feedback_id, disposition, revision=revision, reason=reason)
        )

    def _check_interaction_scope(self, update: SpooltailFeedback) -> None:
        self._feedback.require_active()
        if update.task_id != self._task_id or update.feedback_id != update.payload.get("interaction_id"):
            raise InteractionRejected("interaction_mismatch")
        self._interactive = True

    def validate_interaction(
        self,
        update: SpooltailFeedback,
        *,
        descriptor: InteractionDescriptor,
        state: InteractionMeta,
        conversation: ConversationDescriptor | dict[str, Any] | None = None,
    ) -> InteractionCommand:
        """Revalidate a retained update against the task and its current checkpoint."""
        self._check_interaction_scope(update)
        try:
            command = InteractionCommand.model_validate(update.payload)
            if conversation is None:
                descriptor.validate_command(command)
            else:
                ConversationDescriptor.model_validate(conversation).validate_command(descriptor, command)
        except ValueError:
            raise InteractionRejected("invalid_command") from None
        state.check_reply(command)
        return command

    async def publish_interaction(
        self,
        *,
        status: _InteractionStatus,
        state: InteractionMeta,
        conversation: ConversationMeta | dict[str, Any] | None = None,
        revision_usage: RevisionUsage | dict[str, Any] | None = None,
        message: str | None = None,
        result: dict[str, Any] | None = None,
    ) -> None:
        """Publish the public state or question on the existing task status feed."""
        self._feedback.require_active()
        if status == "feedback" and not (state.interaction_id and state.action and state.disposition):
            raise ValueError("Interaction feedback requires an ID, action and disposition")
        if state.parent_task_id == self._task_id:
            raise ValueError("Child task must have a distinct ID")
        meta = {"interaction": state.model_dump(mode="json")}
        if result is not None and (status == "waiting_for_approval" or "approve" in (state.allowed_actions or [])):
            raise ValueError("Cannot publish a result while approval is pending")
        content = ConversationMeta.model_validate(conversation) if conversation is not None else None
        usage = RevisionUsage.model_validate(revision_usage) if revision_usage is not None else None
        if usage is not None:
            usage.validate_event(status, content)
            meta["revision_usage"] = usage.model_dump()
        if content is not None:
            content.validate_event(status, result)
            if content.content_revision is not None:
                assert result is not None
                if state.revision < self._partial_cursor[0]:
                    raise ValueError("Cannot publish a snapshot from a superseded revision")
                # Remember identity without retaining another copy of every draft.
                identity = (
                    sha256(result["text"].encode()).digest(),
                    content.parent_content_revision,
                    content.description,
                    usage,
                )
                if self._snapshots.setdefault(content.content_revision, identity) != identity:
                    raise ValueError("Cannot change a published snapshot or its usage")
            if content.partial:
                assert content.sequence is not None
                cursor = (state.revision, content.sequence)
                if cursor <= self._partial_cursor:
                    raise ValueError("Partial sequence must increase within the current revision")
                self._partial_cursor = cursor
            meta["conversation"] = content.model_dump()
        # A new checkpoint supersedes earlier partials even before the first new chunk.
        if state.revision > self._partial_cursor[0]:
            self._partial_cursor = (state.revision, -1)
        self._interactive = True
        await self.publish_status(status=status, meta=meta, message=message, result=result)

    async def reply(self, update: SpooltailFeedback, *, state: InteractionMeta, message: str) -> None:
        """Answer a validated message and report its application at the supplied revision."""
        self._check_interaction_scope(update)
        if update.payload.get("action") != "message" or not message.strip():
            raise ValueError("A reply requires a message interaction and a nonempty response")
        decision = InteractionMeta.model_validate(
            state.model_dump(exclude={"reason"})
            | {
                "interaction_id": update.feedback_id,
                "action": "message",
                "disposition": "applied",
            }
        )
        await self.publish_interaction(
            status="feedback", state=decision, message=message, conversation={"reply_to": update.feedback_id}
        )

    async def publish_partial(
        self, *, state: InteractionMeta, text: str, sequence: int, status: Literal["running", "revising"] = "running"
    ) -> None:
        """Publish the complete prefix so reconnecting clients can replace earlier output."""
        await self.publish_interaction(
            status=status, state=state, conversation={"partial": True, "sequence": sequence}, result={"text": text}
        )

    async def publish_snapshot(
        self, *, state: InteractionMeta, snapshot: ConversationSnapshot, status: _InteractionStatus = "running"
    ) -> None:
        """Announce a committed task-local snapshot without allocating another content ID."""
        if snapshot.task_id != self._task_id:
            raise ValueError("Snapshot belongs to another task")
        await self.publish_interaction(
            status=status,
            state=state,
            conversation=snapshot.metadata,
            revision_usage=snapshot.usage,
            result={"text": snapshot.text},
        )

    async def publish_interaction_decision(
        self,
        update: SpooltailFeedback,
        *,
        disposition: Literal["applied", "rejected"],
        revision: int,
        reason: str | None = None,
    ) -> None:
        """Report the resulting revision, unchanged on rejection, without echoing the input."""
        self._check_interaction_scope(update)
        state = InteractionMeta(
            revision=revision,
            interaction_id=update.feedback_id,
            action=update.payload["action"],
            disposition=disposition,
            reason=reason,
        )
        await self.publish_interaction(status="feedback", state=state)

    async def publish_status(
        self,
        event: StatusEventEnvelope | None = None,
        *,
        status: str | None = None,
        message: str | None = None,
        meta: dict[str, Any] | None = None,
        result: dict[str, Any] | None = None,
        event_id: str | None = None,
        service: str | None = None,
    ) -> None:
        if self._deferred is not None:
            raise RuntimeError("Cannot publish status after deferring a task")
        if (event is None) == (status is None):
            raise ValueError("Pass either a StatusEventEnvelope or status keyword fields")
        if event is None:
            assert status is not None
            if self._interaction_revision is not None:
                meta = {"interaction": {"revision": self._interaction_revision}} | (meta or {})
            event = _SpooltailStatusEvent(
                task_id=self._task_id,
                status=status,
                message=message,
                meta=meta or {},
                result=result,
                event_id=event_id,
                service=service if service is not None else self._service,
                correlation_id=self.correlation_id,
                attempt_id=self.attempt_id,
            )
        else:
            event = event.model_copy(
                update={
                    "task_id": self._task_id,
                    "correlation_id": event.correlation_id or self.correlation_id,
                    "attempt_id": self.attempt_id,
                }
            )
        if self._terminal is not None:
            raise ValueError("The Spooltail task already has a pending terminal status")
        kind = event.status.lower()
        if kind in {"completed", "failed"} or (kind == "cancelled" and self._cancellation_enabled):
            self._terminal = event
        elif self._portable:
            await cast(shared.Backend, self._client).publish(
                self._status_topic, event.as_transport_dict(), lease=self._lease
            )
        else:
            await self._client.publish(self._status_topic, event.as_transport_dict())

    def _default_status(self, status: str, message: str | None = None) -> StatusEventEnvelope:
        return _SpooltailStatusEvent(
            task_id=self._task_id,
            status=status,
            correlation_id=self.correlation_id,
            service=self._service,
            message=message,
            meta=self._execution_meta,
            attempt_id=self.attempt_id,
        )


class SpooltailTaskConsumer:
    """Processes one lease at a time. Workers sharing a group compete for the same tasks."""

    def __init__(
        self,
        *,
        client: SpooltailClient | shared.Backend,
        handler: Callable[[TaskEnvelope, SpooltailTaskContext], Awaitable[None]] | None = None,
        profile: Callable[[TaskEnvelope, SpooltailTaskContext], Awaitable[None]] | None = None,
        task_topic: str = "relayna.tasks",
        status_topic: str = "relayna.status",
        group: str = "relayna.workers",
        retry_policy: RetryPolicy | None = None,
        lease_ms: int = 30_000,
        idle_retry_seconds: float = 0.25,
        cancel_topic: str | None = None,
        cancel_check_seconds: float | None = 0.25,
        cancel_grace_seconds: float = 5.0,
        feedback_topic: str | None = None,
    ) -> None:
        selected_handler = handler if handler is not None else profile
        if selected_handler is None or (handler is not None and profile is not None):
            raise ValueError("Configure exactly one Spooltail handler or execution profile")
        if not task_topic or not status_topic or task_topic == status_topic:
            raise ValueError("Spooltail requires distinct task and status topics")
        if cancel_topic is not None and (not cancel_topic or cancel_topic in {task_topic, status_topic}):
            raise ValueError("Spooltail requires a distinct cancellation topic")
        if cancel_check_seconds is not None and cancel_check_seconds <= 0:
            raise ValueError("cancel_check_seconds must be positive")
        if not isfinite(cancel_grace_seconds) or cancel_grace_seconds <= 0:
            raise ValueError("cancel_grace_seconds must be finite and positive")
        if feedback_topic is not None:
            if not feedback_topic or feedback_topic in {task_topic, status_topic, cancel_topic}:
                raise ValueError("Spooltail requires a distinct feedback topic")
            if isinstance(selected_handler, SpooltailCellProfile | SpooltailProcessProfile):
                raise ValueError("Spooltail feedback requires a local handler or supervisor")
        if not group:
            raise ValueError("Spooltail worker group must not be empty")
        if not 1 <= lease_ms <= 3_600_000:
            raise ValueError("Spooltail lease_ms must be 1..3600000")
        if idle_retry_seconds <= 0:
            raise ValueError("idle_retry_seconds must be positive")
        if retry_policy is not None:
            if retry_policy.max_retries < 0 or not 0 <= retry_policy.delay_ms <= 3_600_000:
                raise ValueError("Spooltail requires nonnegative max_retries and delay_ms in 0..3600000")
            if retry_policy.retry_priority_step is not None:
                raise ValueError("Spooltail does not support retry priority")

        self._client = client
        self._handler = selected_handler
        self._task_topic = task_topic
        self._status_topic = status_topic
        self._group = group
        self._max_retries = retry_policy.max_retries if retry_policy is not None else 0
        self._retry_delay_ms = retry_policy.delay_ms if retry_policy is not None else 0
        self._lease_ms = lease_ms
        self._idle_retry_seconds = idle_retry_seconds
        self._cancel_topic = cancel_topic
        self._cancel_check_seconds = cancel_check_seconds
        self._cancel_grace_seconds = cancel_grace_seconds
        self._feedback_topic = feedback_topic
        self._recover_revision: Callable[[str], Awaitable[int]] | None = None
        self._process_profile = isinstance(selected_handler, SpooltailProcessProfile)
        self._stop = asyncio.Event()

    _portable = False

    @property
    def _actions(self) -> Any:
        if self._portable:
            return shared.Action
        from relayna_spooltail import SettlementAction  # ty: ignore[unresolved-import]

        return SettlementAction

    @property
    def _stale(self) -> type[Exception]:
        if self._portable:
            return shared.StaleLeaseError
        from relayna_spooltail import StaleLeaseError  # ty: ignore[unresolved-import]

        return StaleLeaseError

    def _transient(self, exc: Exception) -> bool:
        return (
            isinstance(exc, shared.TransientError | shared.SubscriptionError) if self._portable else _is_transient(exc)
        )

    def stop(self) -> None:
        """Finish any outstanding claim and its delivery, then stop claiming work."""
        self._stop.set()

    async def run_forever(self, *, claim_wait_ms: int = 0) -> None:
        """Serve until stopped. Opt in to bounded waits with a compatible broker and client."""
        if type(claim_wait_ms) is not int or not 0 <= claim_wait_ms <= 30_000:
            raise ValueError("claim_wait_ms must be an integer in 0..30000")
        while not self._stop.is_set():
            try:
                if claim_wait_ms:
                    lease = await self._client.claim(
                        self._task_topic, self._group, lease_ms=self._lease_ms, wait_ms=claim_wait_ms
                    )
                    if lease is not None:
                        await self._handle_lease(lease)
                    # The broker already waited on an empty claim.
                    continue
                if await self.run_once():
                    continue
            except Exception as exc:
                if not isinstance(exc, self._stale) and not self._transient(exc):
                    raise
                logger.warning("Worker could not finish a broker operation", exc_info=not self._portable)
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._idle_retry_seconds)
            except TimeoutError:
                pass

    async def run_once(self) -> bool:
        """Poll once and process a delivery. Return False if there was no available work."""
        lease = await self._client.claim(self._task_topic, self._group, lease_ms=self._lease_ms)
        if lease is None:
            return False
        await self._handle_lease(lease)
        return True

    async def _handle_lease(self, lease: Lease) -> None:
        try:
            await self._process_delivery(lease)
        finally:
            if self._portable:
                await cast(shared.Backend, self._client).abandon(lease)

    async def _process_delivery(self, lease: Lease) -> None:
        actions = self._actions
        try:
            task = TaskEnvelope.model_validate(lease.record.event)
            if task.priority is not None:
                raise ValueError("Spooltail does not support task priority")
        except ValueError:
            logger.warning("Dead-lettering invalid Spooltail task")
            await self._client.settle(lease, actions.DEAD_LETTER)
            return

        context = SpooltailTaskContext(
            self._client,
            self._status_topic,
            task,
            generation=lease.generation,
            deferrals=getattr(lease, "deferrals", 0),
            max_retries=self._max_retries,
            cancellation_enabled=self._cancel_topic is not None,
            feedback_topic=self._feedback_topic,
        )
        context._portable = self._portable
        context._interactive = self._portable and self._feedback_topic is not None
        context._lease = lease
        terminal = await self._process(lease, task, context)
        if isinstance(terminal, _Deferred):
            if not hasattr(actions, "DEFER"):
                raise RuntimeError("Deferral requires a Spooltail client with DEFER support")
            await self._client.settle(lease, actions.DEFER, delay_ms=terminal.delay_ms)
        elif terminal is None:
            await self._client.settle(lease, actions.RETRY, delay_ms=self._retry_delay_ms)
        else:
            payload = terminal.as_transport_dict()
            status = terminal.status.lower()
            if status == "failed":
                payload["meta"] = terminal.meta | {
                    "spooltail_retry": {"attempt": context.retry_attempt, "max_retries": context.max_retries}
                }
            if self._recover_revision is not None and "interaction" not in terminal.meta:
                # Cancellation or retry exhaustion can settle a lease before the handler runs.
                revision = context._interaction_revision
                if revision is None:
                    revision = await self._recover_revision(task.task_id)
                payload["meta"]["interaction"] = {"revision": revision}
            completion_options = {}
            if status == "completed" and context._finalization_id is not None:
                completion_options["finalization_id"] = context._finalization_id
            try:
                await self._client.complete(lease, self._status_topic, payload, **completion_options)
            except Exception as exc:
                if not self._transient(exc):
                    raise
                # An exact replay is safe even if the first request already acknowledged the lease.
                await self._client.complete(lease, self._status_topic, payload, **completion_options)

    async def _process(
        self, lease: Lease, task: TaskEnvelope, context: SpooltailTaskContext
    ) -> StatusEventEnvelope | _Deferred | None:
        if self._process_profile and context.redelivered:
            last_status = await self._client.latest(self._status_topic, task.task_id)
            meta = last_status.event.get("meta") if last_status is not None else None
            if isinstance(meta, dict) and meta.get(_PROCESS_STATUS_META) is True:
                # A previous owner may have lost its lease or crashed after spawning.
                return context._default_status("failed", "The previous task process could not be confirmed stopped")
        if self._cancel_topic is not None:
            prior_request = await self._client.latest(self._cancel_topic, task.task_id)
            if prior_request is not None and _cancellation_mode(prior_request.event) is not None:
                return context._default_status("cancelled")
        if context.retry_attempt > self._max_retries:
            return context._default_status("failed", "Task exhausted its delivery attempts")

        handler = asyncio.create_task(self._invoke(task, context))
        renewal = asyncio.create_task(self._renew(lease))
        active = [handler, renewal]
        cancellation = None
        if self._cancel_topic is not None:
            cancellation = asyncio.create_task(self._wait_for_cancellation(self._cancel_topic, task.task_id))
            active.append(cancellation)
        try:
            done, _ = await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
            if renewal in done:
                await renewal
            if handler not in done and cancellation is not None and cancellation in done:
                mode = await cancellation
                context._process_cancellation = (mode, self._cancel_grace_seconds)
                handler.cancel()
                # Observe lease loss while an interrupted handler is cleaning up.
                cleanup_done, _ = await asyncio.wait((handler, renewal), return_when=asyncio.FIRST_COMPLETED)
                if renewal in cleanup_done:
                    await renewal
                if not handler.cancelled():
                    try:
                        await handler
                    except _HandlerFailed as exc:
                        if self._process_profile:
                            raise _ProcessStopUnconfirmed from exc
                        logger.warning("Task handler failed during cancellation", exc_info=not self._portable)
                return context._default_status("cancelled")
            await handler
        except _ProcessStopUnconfirmed:
            return context._default_status("failed", "Task process could not be confirmed stopped")
        except _HandlerFailed as exc:
            # An admission seal may lose a race with a durable cancellation.
            if self._portable and self._cancel_topic is not None:
                request = await self._client.latest(self._cancel_topic, task.task_id)
                if request is not None and _cancellation_mode(request.event) is not None:
                    return context._default_status("cancelled")
            if context.retry_attempt < self._max_retries:
                return None
            logger.warning(
                "Task %s exhausted its retries", context._task_id, exc_info=None if self._portable else exc.__cause__
            )
            return context._default_status("failed", "Task handler failed")
        finally:
            context._lease = None
            context._process_cancellation = None
            for pending in active:
                if not pending.done():
                    pending.cancel()
            try:
                await context._feedback.close()
            finally:
                await asyncio.gather(*active, return_exceptions=True)

        return context._deferred or context._terminal or context._default_status("completed")

    async def _wait_for_cancellation(self, topic: str, task_id: str) -> SpooltailCancellationMode:
        if self._cancel_check_seconds is None:
            # Replay also covers a cancellation between the preflight check and subscription.
            async with aclosing(self._client.subscribe(topic, task_id)) as updates:
                async for delivery in updates:
                    if delivery.kind == "status" and (mode := _cancellation_mode(delivery.data)) is not None:
                        break
                else:
                    raise RuntimeError("Cancellation subscription ended during work")
        else:
            while True:
                record = await self._client.latest(topic, task_id)
                if record is not None and (mode := _cancellation_mode(record.event)) is not None:
                    break
                await asyncio.sleep(self._cancel_check_seconds)
        if mode == "hard" and not self._process_profile:
            logger.warning("Spooltail task %s received hard cancellation without process support", task_id)
            await asyncio.Future()
        return mode

    async def _invoke(self, task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        try:
            await self._handler(task, context)
            if context._interactive and context._deferred is None and context._finalization_id is None:
                if context._terminal is None or context._terminal.status.lower() == "completed":
                    raise RuntimeError("Seal feedback before completing an interactive task")
        except (_ProcessStopUnconfirmed, self._stale):
            raise
        except Exception as exc:
            if self._transient(exc):
                raise
            raise _HandlerFailed from exc

    async def _renew(self, lease: Lease) -> None:
        actions = self._actions
        while True:
            await asyncio.sleep(self._lease_ms / 3000)
            await self._client.settle(lease, actions.RENEW, delay_ms=self._lease_ms)


class _PortableConsumer(SpooltailTaskConsumer):
    """Use the shared backend protocol while preserving native clients for legacy consumers."""

    _portable = True


class _HandlerFailed(Exception):
    pass


def _cancellation_mode(event: dict[str, Any]) -> SpooltailCancellationMode | None:
    if event.get("event_id") != "cancel":
        return None
    if "payload" not in event:
        return "graceful"
    payload = event["payload"]
    match payload.get("mode") if isinstance(payload, dict) else None:
        case "graceful":
            return "graceful"
        case "hard":
            return "hard"
        case "auto":
            return "auto"
        case _:
            return None
