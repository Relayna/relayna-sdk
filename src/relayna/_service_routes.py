"""Portable service routes. Keep legacy router discovery and admission independent."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, Literal, cast

from fastapi import APIRouter, HTTPException, Path, Request
from pydantic import BaseModel, ConfigDict

from ._portable_types import ConflictError, CursorGapError, MissingTaskError, SealedError, TransientError
from .api.capabilities_routes import STATUS_CAPABILITY_ROUTE_IDS, relayna_version
from .api.schemas import AliasConfigSummary, CapabilityDocument, CapabilityServiceMetadata
from .api.status_routes import _create_status_router
from .contracts import InteractionCommand, InteractionReceipt
from .service import RelaynaService, ServiceProfile
from .spooltail._interactions import _read_command
from .spooltail.contracts import _TASK_ID_PATTERN
from .spooltail.fastapi import _SpooltailStatusSource, _TaskSubmission

if TYPE_CHECKING:
    from ._spooltail import SpooltailBackend


class _Capabilities(CapabilityDocument):
    service_profile: ServiceProfile


class _Cancel(BaseModel):
    model_config = ConfigDict(extra="forbid")
    mode: Literal["graceful"] = "graceful"


@contextmanager
def _http_errors() -> Iterator[None]:
    try:
        yield
    except MissingTaskError as exc:
        raise HTTPException(404, "Task was not found") from exc
    except (ConflictError, SealedError) as exc:
        raise HTTPException(409, "Conflicting request or closed task") from exc
    except CursorGapError as exc:
        raise HTTPException(410, {"earliest_event_id": exc.earliest_event_id}) from exc
    except ValueError as exc:
        raise HTTPException(422, "Invalid task or input") from exc
    except TransientError as exc:
        raise HTTPException(503, "Service unavailable") from exc


class _StatusSource(_SpooltailStatusSource):
    _portable = True

    async def get_latest(self, task_id: str) -> dict[str, Any] | None:
        with _http_errors():
            return await super().get_latest(task_id)


def service_router(service: RelaynaService) -> APIRouter:
    profile = service.profile
    status_topic = f"{service.name}.status"
    source = _StatusSource(service._client, status_topic)
    router = _create_status_router(sse_stream=source, latest_status_store=source, latest_retry_attempts=1)
    flags = ["relayna.service.v1", "relayna.task_history.v1"]
    if profile.backend == "spooltail":
        flags.extend(["spooltail.task_history.v1", "spooltail.broker.v1"])
        if profile.cancellation:
            flags.append("spooltail.cancel.v1")

        @router.get("/relayna/broker")
        async def broker_stats() -> dict[str, Any]:
            with _http_errors():
                client = cast("SpooltailBackend", service._client())
                stats = await client.stats()
                return {
                    "broker": "spooltail",
                    "payload_reads": stats.payload_reads,
                    "recovered_frames": stats.recovered_frames,
                }

    @router.get("/history/{task_id}")
    async def history(task_id: str = Path(pattern=_TASK_ID_PATTERN), after: str | None = None) -> dict[str, Any]:
        with _http_errors():
            records = await service._client().history(status_topic, task_id, after=after)
        return {"task_id": task_id, "count": len(records), "events": [record.event for record in records]}

    @router.post("/tasks", status_code=202)
    async def submit_task(task: _TaskSubmission) -> dict[str, str]:
        with _http_errors():
            await service._submit(task)
        return {"task_id": task.task_id}

    if profile.cancellation:
        flags.append("relayna.cancel.v1")

        @router.post("/tasks/{task_id}/cancel", status_code=202)
        async def cancel_task(
            task_id: str = Path(pattern=_TASK_ID_PATTERN), request: _Cancel | None = None
        ) -> dict[str, str]:
            with _http_errors():
                status = await service.latest(task_id)
                if status and status.event.get("status") in ("completed", "failed", "cancelled"):
                    raise HTTPException(409, "Task is already terminal")
                await service._client().publish(f"{service.name}.cancel", {"task_id": task_id, "event_id": "cancel"})
            return {"task_id": task_id}

    if profile.mode != "standard":
        flags.append("relayna.interactions.v1")
        if service.conversation is not None:
            flags.append("relayna.conversation.v1")

        @router.post(
            "/tasks/{task_id}/interactions",
            status_code=202,
            openapi_extra={
                "requestBody": {
                    "required": True,
                    "content": {"application/json": {"schema": InteractionCommand.model_json_schema()}},
                }
            },
        )
        async def submit_interaction(
            request: Request, task_id: str = Path(pattern=_TASK_ID_PATTERN)
        ) -> InteractionReceipt:
            command = await _read_command(request, service.descriptor, service.conversation)
            authorize = service.authorize_interaction
            if authorize is None or await authorize(request, task_id, command.model_dump()) is not True:
                raise HTTPException(403, "Interaction denied")
            with _http_errors():
                offset = await service._client().send_feedback(
                    task_id, command.model_dump(), feedback_id=command.interaction_id
                )
            return InteractionReceipt(
                task_id=task_id, interaction_id=command.interaction_id, status="received", offset=offset
            )

    @router.get("/relayna/capabilities")
    async def capabilities() -> _Capabilities:
        return _Capabilities(
            relayna_version=relayna_version(),
            topology_kind=profile.backend,
            alias_config_summary=AliasConfigSummary(),
            supported_routes=list(STATUS_CAPABILITY_ROUTE_IDS),
            feature_flags=flags,
            service_profile=profile,
            interaction=service.descriptor if profile.mode != "standard" else None,
            conversation=service.conversation,
            service_metadata=CapabilityServiceMetadata(
                service_title=service.name,
                capability_path="/relayna/capabilities",
                discovery_source="live",
                compatibility="capabilities_v1",
            ),
        )

    return router
