from __future__ import annotations

import asyncio
import re
from collections.abc import AsyncIterator, Callable
from contextlib import aclosing
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Literal

from fastapi import APIRouter, HTTPException
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, field_validator

from .. import _portable_types as shared
from ..api.capabilities_routes import STATUS_CAPABILITY_ROUTE_IDS, relayna_version
from ..api.schemas import AliasConfigSummary, CapabilityDocument, CapabilityServiceMetadata
from ..api.status_routes import _create_status_router
from ..contracts import ConversationDescriptor, InteractionDescriptor
from ..status.stream import _sse_comment, _sse_event
from ._cancellation import _register_cancellation_route
from ._feedback_gateway import _FeedbackAuthorization, _is_websocket_url, _register_feedback_gateway
from ._interactions import _InteractionAuthorization, _register_interaction_route
from ._recovery import _RECOVERY_ROUTES, _RECOVERY_TASK_ID, _register_recovery_routes
from ._submission import _publish_submission
from .contracts import _TASK_ID_PATTERN, SpooltailCancellationMode, spooltail_task_event

if TYPE_CHECKING:
    from relayna_spooltail import SpooltailClient  # ty: ignore[unresolved-import]

_KEEPALIVE_SECONDS = 15.0
_CAPABILITY_PATH = "/relayna/capabilities"
_HISTORY_FEATURE = "spooltail.task_history.v1"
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


def create_spooltail_status_router(
    *,
    get_client: Callable[[], SpooltailClient],
    status_topic: str = "relayna.status",
    task_topic: str | None = None,
    service: str | None = None,
    cancel_topic: str | None = None,
    cancel_modes: tuple[SpooltailCancellationMode, ...] = ("graceful",),
    feedback_topic: str | None = None,
    spooltail_ws_url: str | None = None,
    authorize_feedback: _FeedbackAuthorization | None = None,
    interaction: InteractionDescriptor | dict[str, Any] | None = None,
    authorize_interaction: _InteractionAuthorization | None = None,
    conversation: ConversationDescriptor | dict[str, Any] | None = None,
    broker_version: str | None = None,
    recovery_enabled: bool = False,
) -> APIRouter:
    """Serve broker-backed status and optionally accept tasks for a configured service."""
    if cancel_topic is not None and (not cancel_topic or not task_topic or cancel_topic in {task_topic, status_topic}):
        raise ValueError("Spooltail cancellation requires submission and a distinct cancellation topic")
    if "graceful" not in cancel_modes or len(set(cancel_modes)) != len(cancel_modes):
        raise ValueError("Spooltail cancellation modes must be distinct and include graceful")
    if set(cancel_modes) - {"graceful", "hard", "auto"}:
        raise ValueError("Unknown Spooltail cancellation mode")
    extended_cancellation = cancel_modes != ("graceful",)
    if extended_cancellation and (cancel_topic is None or spooltail_ws_url is None):
        raise ValueError("Spooltail cancellation modes require a cancellation topic and broker WebSocket URL")
    if spooltail_ws_url is not None and not _is_websocket_url(spooltail_ws_url):
        raise ValueError("Spooltail requires a ws:// or wss:// broker URL")
    if feedback_topic is not None:
        if not feedback_topic or not task_topic or feedback_topic in {task_topic, status_topic, cancel_topic}:
            raise ValueError("Spooltail feedback requires submission and a distinct feedback topic")
        if spooltail_ws_url is None or authorize_feedback is None:
            raise ValueError("Spooltail feedback requires a broker WebSocket URL and authorization policy")
    elif authorize_feedback is not None:
        raise ValueError("Spooltail feedback authorization requires a feedback topic")
    if interaction is not None and (feedback_topic is None or authorize_interaction is None):
        raise ValueError("Interactions require configured Spooltail feedback and an interaction authorization policy")
    if interaction is None and authorize_interaction is not None:
        raise ValueError("Interaction authorization requires an interaction descriptor")
    descriptor = (
        InteractionDescriptor.model_validate(interaction).model_copy(deep=True) if interaction is not None else None
    )
    capability = None
    if conversation is not None:
        if descriptor is None:
            raise ValueError("Conversation requires an interaction descriptor")
        capability = ConversationDescriptor.model_validate(conversation).model_copy(deep=True)
        capability.validate_actions(descriptor)
    if recovery_enabled and task_topic is None:
        raise ValueError("Spooltail recovery requires task submission")
    source = _SpooltailStatusSource(get_client, status_topic)
    router = _create_status_router(sse_stream=source, latest_status_store=source)

    @router.get("/relayna/broker")
    async def broker_stats() -> dict[str, Any]:
        stats = await get_client().stats()
        snapshot = {
            "broker": "spooltail",
            "payload_reads": stats.payload_reads,
            "recovered_frames": stats.recovered_frames,
        }
        if broker_version:
            snapshot["version"] = broker_version
        return snapshot

    @router.get("/history/{task_id}")
    async def task_history(task_id: str, after: str | None = None) -> dict[str, Any]:
        from relayna_spooltail import CursorGapError  # ty: ignore[unresolved-import]

        try:
            records = await get_client().history(status_topic, task_id, after=after)
        except CursorGapError as exc:
            raise HTTPException(status_code=410, detail={"earliest_event_id": exc.earliest_event_id}) from exc
        return {"task_id": task_id, "count": len(records), "events": [record.event for record in records]}

    @router.get(_CAPABILITY_PATH, response_model=CapabilityDocument)
    async def capabilities() -> CapabilityDocument:
        return CapabilityDocument(
            relayna_version=relayna_version(),
            topology_kind="spooltail",
            alias_config_summary=AliasConfigSummary(),
            supported_routes=list(STATUS_CAPABILITY_ROUTE_IDS) + (list(_RECOVERY_ROUTES) if recovery_enabled else []),
            feature_flags=[_HISTORY_FEATURE, "spooltail.broker.v1"]
            + (["spooltail.cancel.v1"] if cancel_topic is not None else [])
            + ([f"spooltail.cancel.{mode}.v1" for mode in cancel_modes] if extended_cancellation else [])
            + (["spooltail.feedback.v1"] if feedback_topic is not None else [])
            + (["spooltail.recovery.v1"] if recovery_enabled else [])
            + (["relayna.interactions.v1"] if descriptor is not None else [])
            + (["relayna.conversation.v1"] if capability is not None else []),
            conversation=capability,
            interaction=descriptor,
            service_metadata=CapabilityServiceMetadata(
                service_title=service,
                capability_path=_CAPABILITY_PATH,
                discovery_source="live",
                compatibility="capabilities_v1",
            ),
        )

    if task_topic is not None:
        if not task_topic or task_topic == status_topic or not service:
            raise ValueError("Spooltail submission requires a distinct task topic and a configured service")

        @router.post("/tasks", status_code=202)
        async def submit_task(task: _TaskSubmission) -> dict[str, str]:
            if recovery_enabled and _RECOVERY_TASK_ID.fullmatch(task.task_id):
                raise HTTPException(status_code=422, detail="Task ID is reserved for recovery")
            if task.service is not None and task.service != service:
                raise HTTPException(status_code=422, detail="Task service does not match this endpoint")
            if descriptor is not None:
                try:
                    descriptor.validate_submission(task.task_id, task.payload)
                except ValueError as exc:
                    raise HTTPException(status_code=422, detail="Invalid interaction task input") from exc
            event = spooltail_task_event(
                task.model_dump(exclude_none=True) | {"service": service, "created_at": task.created_at.astimezone(UTC)}
            )
            await _publish_submission(
                get_client(), task_topic, event, timestamp_supplied="created_at" in task.model_fields_set
            )
            return {"task_id": task.task_id}

        if recovery_enabled:
            _register_recovery_routes(router, get_client, task_topic, status_topic, service)

        if cancel_topic is not None:
            _register_cancellation_route(
                router,
                get_client,
                task_topic,
                status_topic,
                cancel_topic,
                cancel_modes,
                spooltail_ws_url if extended_cancellation else None,
            )

        if feedback_topic is not None:
            assert spooltail_ws_url is not None and authorize_feedback is not None
            _register_feedback_gateway(
                router, spooltail_ws_url, task_topic, status_topic, feedback_topic, authorize_feedback
            )

            if descriptor is not None:
                assert authorize_interaction is not None
                _register_interaction_route(
                    router,
                    spooltail_ws_url,
                    task_topic,
                    status_topic,
                    feedback_topic,
                    descriptor,
                    authorize_interaction,
                    capability,
                )

    return router


class _SpooltailStatusSource:
    _portable = False

    def __init__(self, get_client: Callable[[], SpooltailClient | shared.Backend], topic: str) -> None:
        self._get_client = get_client
        self._topic = topic

    async def get_latest(self, task_id: str) -> dict[str, Any] | None:
        record = await self._get_client().latest(self._topic, task_id)
        return record.event if record is not None else None

    async def stream(self, task_id: str, *, last_event_id: str | None = None) -> AsyncIterator[bytes]:
        if self._portable:
            gap, failure = shared.CursorGapError, shared.SubscriptionError
        else:
            from relayna_spooltail import CursorGapError, SubscriptionError  # ty: ignore[unresolved-import]

            gap, failure = CursorGapError, SubscriptionError

        subscription = self._get_client().subscribe(self._topic, task_id, after=last_event_id)
        try:
            async with aclosing(subscription):
                while True:
                    # Keep one read in flight across heartbeats. Timing out anext itself
                    # would cancel the underlying broker subscription.
                    read = asyncio.ensure_future(anext(subscription, None))
                    try:
                        while not read.done():
                            await asyncio.wait({read}, timeout=_KEEPALIVE_SECONDS)
                            if not read.done():
                                yield _sse_comment("keepalive")
                        delivery = read.result()
                    finally:
                        if not read.done():
                            read.cancel()
                        await asyncio.gather(read, return_exceptions=True)
                    if delivery is None:
                        return
                    yield _sse_event(delivery.data, event_type=delivery.kind)
        except gap as exc:
            yield _sse_event({"earliest_event_id": exc.earliest_event_id}, event_type="gap")
        except (failure, shared.TransientError) as exc:
            message = "Subscription unavailable" if self._portable else str(exc)
            yield _sse_event({"error": message}, event_type="error")
