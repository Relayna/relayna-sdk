"""One application-facing API for Relayna services."""

from __future__ import annotations

import os
import re
from collections.abc import Awaitable, Callable
from contextlib import AsyncExitStack
from datetime import UTC
from pathlib import Path
from types import TracebackType
from typing import Any, Literal, Self
from urllib.parse import urlsplit

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict

from ._portable_types import Backend, Record
from .consumer import RetryPolicy
from .contracts import ConversationDescriptor, InteractionDescriptor, TaskEnvelope
from .contracts.interactions import _ObjectSchema
from .spooltail._feedback_gateway import _is_websocket_url
from .spooltail._interactions import _InteractionAuthorization
from .spooltail._submission import _publish_once
from .spooltail.contracts import spooltail_task_event
from .spooltail.fastapi import _TaskSubmission
from .spooltail.worker import SpooltailTaskContext as ServiceContext
from .spooltail.worker import _PortableConsumer

type Handler = Callable[[TaskEnvelope, ServiceContext], Awaitable[None]]


class ServiceProfile(BaseModel):
    """Public discovery fields. Connection settings are never part of the profile."""

    model_config = ConfigDict(strict=True, extra="forbid", frozen=True)
    version: Literal["1.0"] = "1.0"
    backend: Literal["spooltail", "rabbitmq_redis"]
    mode: Literal["standard", "interactive", "conversational"]
    title: str
    description: str
    input_schema: _ObjectSchema
    side_effects: Literal["read_only", "external"]
    output: Literal["text", "sources"]
    cancellation: bool


def _url(key: str, schemes: tuple[str, ...]) -> str:
    path = os.getenv(f"{key}_FILE")
    try:
        if path is not None and key in os.environ:
            raise ValueError
        raw = Path(path).read_text().strip() if path is not None else os.environ[key]
        parts = urlsplit(raw)
        if (
            parts.scheme in schemes
            and parts.hostname
            and parts.port != 0
            and not parts.fragment
            and not re.search(r"[\s\x00-\x1f\x7f]", raw)
        ):
            return raw
    except (KeyError, OSError, ValueError):
        pass
    raise ValueError(f"Set exactly one valid {key} or {key}_FILE")


def _target() -> str:
    target = os.getenv("SPOOLTAIL_TARGET", "spooltail:7443")
    try:
        parts = urlsplit("//" + target)
        if parts.hostname and parts.port and parts.username is None and not re.search(r"[\s/?#]", target):
            return target
    except ValueError:
        pass
    raise ValueError("SPOOLTAIL_TARGET must specify host:port")


class RelaynaService:
    """Bind one service name, mode and backend for the lifetime of an application."""

    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        mode: str | None = None,
        backend: str | None = None,
        conversation: ConversationDescriptor | dict[str, Any] | None = None,
        side_effects: Literal["read_only", "external"] = "external",
        output: Literal["text", "sources"] = "text",
        cancellation: bool = False,
        authorize_interaction: _InteractionAuthorization | None = None,
        retry_policy: RetryPolicy | None = None,
        cancel_check_seconds: float | None = 0.25,
        lease_ms: int = 30_000,
        spooltail_tls: bool = False,
    ):
        if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", name):
            raise ValueError("Invalid service name")
        self.name = name
        spec = InteractionDescriptor.model_validate(descriptor).model_copy(deep=True)
        if spec.description is None:
            spec.description = spec.title
        self.descriptor = spec
        self.profile = ServiceProfile.model_validate(
            {
                "mode": os.getenv("RELAYNA_MODE", "standard") if mode is None else mode,
                "backend": os.getenv("RELAYNA_BACKEND", "rabbitmq_redis") if backend is None else backend,
                "title": spec.title,
                "description": spec.description,
                "input_schema": spec.input_schema,
                "side_effects": side_effects,
                "output": output,
                "cancellation": cancellation,
            }
        )
        if spec.input_schema.properties.keys() & {"parent_task_id", "parent_revision", "parent_service"}:
            raise ValueError("Parent fields are reserved for task lineage")
        for schema in (spec.input_schema, *(action.input_schema for action in spec.actions)):
            if any(key.startswith("$") for key in schema.properties):
                raise ValueError("Property names starting with $ are reserved")
        if self.profile.mode == "interactive" and any(action.name in {"message", "restore"} for action in spec.actions):
            raise ValueError("Message and restore require conversational mode")
        if self.profile.mode == "standard":
            if spec.actions or authorize_interaction is not None:
                raise ValueError("Standard services require empty actions and no interaction policy")
        elif (self.profile.mode == "interactive" and not spec.actions) or not callable(authorize_interaction):
            raise ValueError("Interactive services require actions and all interactions require authorization")
        if (self.profile.mode == "conversational") != (conversation is not None):
            raise ValueError("Only conversational services require a conversation descriptor")
        self.conversation = None
        if conversation is not None:
            capability = ConversationDescriptor.model_validate(conversation).model_copy(deep=True)
            capability.validate_actions(spec)
            if (capability.side_effects, capability.output) != (side_effects, output):
                raise ValueError("Conversation must agree with service side effects and output")
            self.conversation = capability
        self.authorize_interaction = authorize_interaction
        if self.profile.backend == "rabbitmq_redis":
            self._amqp = _url("RELAYNA_AMQP_URL", ("amqp", "amqps"))
            self._redis = _url("RELAYNA_REDIS_URL", ("redis", "rediss"))
        else:
            self._target = _target()
            self._tls = spooltail_tls
            self._ws = os.getenv("SPOOLTAIL_WS_URL", "ws://spooltail:7474/ws")
            if self.profile.mode != "standard" and (not _is_websocket_url(self._ws) or re.search(r"\s", self._ws)):
                raise ValueError("Invalid SPOOLTAIL_WS_URL")
        self._retry_policy = retry_policy
        self._cancel_check_seconds = cancel_check_seconds
        self._lease_ms = lease_ms
        self._stack = AsyncExitStack()
        self._backend: Backend | None = None
        self._worker: _PortableConsumer | None = None
        self._stopped = False

    async def __aenter__(self) -> Self:
        if self._backend is not None:
            raise RuntimeError("Service already open")
        if self.profile.backend == "rabbitmq_redis":
            from ._rabbit import RabbitBackend

            self._backend = await self._stack.enter_async_context(RabbitBackend(self.name, self._amqp, self._redis))
        else:
            from relayna_spooltail import SpooltailClient  # ty: ignore[unresolved-import]

            from ._spooltail import SpooltailBackend

            client = await self._stack.enter_async_context(SpooltailClient(self._target, tls=self._tls))
            self._backend = SpooltailBackend(self.name, client, self._ws)
        self._stopped = False
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, exc: BaseException | None, tb: TracebackType | None
    ) -> None:
        self.stop()
        self._backend = None
        await self._stack.__aexit__(kind, exc, tb)

    def _client(self) -> Backend:
        if self._backend is None:
            raise RuntimeError("Open the service with async with before use")
        return self._backend

    def router(self) -> APIRouter:
        """Build a router before startup. Apply application-level authorization when mounting."""
        from ._service_routes import service_router

        return service_router(self)

    async def ping(self) -> None:
        await self._client().ping()

    async def latest(self, task_id: str) -> Record | None:
        return await self._client().latest(f"{self.name}.status", task_id)

    async def submit(self, task_id: str, payload: dict[str, Any]) -> str:
        """Submit an initial task from Python. Reuse its ID and input on retry."""
        await self._submit(_TaskSubmission(task_id=task_id, payload=payload))
        return task_id

    async def _submit(self, task: _TaskSubmission) -> None:
        if task.service is not None and task.service != self.name:
            raise ValueError("Task service mismatch")
        self.descriptor.validate_submission(task.task_id, task.payload)
        event = spooltail_task_event(
            task.model_dump(exclude_none=True) | {"service": self.name, "created_at": task.created_at.astimezone(UTC)}
        )
        await _publish_once(
            self._client(), f"{self.name}.tasks", event, timestamp_supplied="created_at" in task.model_fields_set
        )

    async def _cancel(self, task_id: str) -> None:
        await self._client().publish(f"{self.name}.cancel", {"task_id": task_id, "event_id": "cancel"})

    def _consumer(self, handler: Handler) -> _PortableConsumer:
        if self._worker is not None:
            raise RuntimeError("Worker already running")
        return _PortableConsumer(
            client=self._client(),
            handler=handler,
            group=f"{self.name}.workers",
            task_topic=f"{self.name}.tasks",
            status_topic=f"{self.name}.status",
            cancel_topic=f"{self.name}.cancel" if self.profile.cancellation else None,
            feedback_topic=f"{self.name}.feedback" if self.profile.mode != "standard" else None,
            retry_policy=self._retry_policy,
            cancel_check_seconds=self._cancel_check_seconds,
            lease_ms=self._lease_ms,
        )

    async def run_once(self, handler: Handler) -> bool:
        """Poll and process one lease. Return False if there was no work."""
        self._worker = self._consumer(handler)
        try:
            return await self._worker.run_once()
        finally:
            self._worker = None

    async def run_forever(self, handler: Handler) -> None:
        """Process one lease at a time until stop() is called."""
        if self._stopped:
            return
        self._worker = self._consumer(handler)
        try:
            await self._worker.run_forever(claim_wait_ms=500)
        finally:
            self._worker = None

    def stop(self) -> None:
        """Stop claiming after the current delivery. Join the worker before leaving the service."""
        self._stopped = True
        if self._worker is not None:
            self._worker.stop()
