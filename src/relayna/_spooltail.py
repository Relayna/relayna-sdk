"""Adapter for the optional native client. Only imported when opening a Spooltail service."""

from __future__ import annotations

from collections.abc import AsyncGenerator, AsyncIterator
from contextlib import aclosing, asynccontextmanager
from typing import Any

import grpc  # ty: ignore[unresolved-import]
import relayna_spooltail as native  # ty: ignore[unresolved-import]

from . import _portable_types as shared
from .spooltail.feedback import SpooltailFeedbackError, SpooltailFeedbackSession


@asynccontextmanager
async def _translate() -> AsyncIterator[None]:
    try:
        yield
    except native.StaleLeaseError as exc:
        raise shared.StaleLeaseError from exc
    except native.FeedbackPendingError as exc:
        raise shared.FeedbackPendingError from exc
    except native.ConflictError as exc:
        raise shared.ConflictError from exc
    except native.CursorGapError as exc:
        raise shared.CursorGapError(exc.earliest_event_id) from exc
    except native.SubscriptionError as exc:
        raise shared.SubscriptionError from exc
    except grpc.aio.AioRpcError as exc:
        if exc.code() == grpc.StatusCode.NOT_FOUND:
            raise shared.MissingTaskError from exc
        if exc.code() == grpc.StatusCode.INVALID_ARGUMENT:
            raise ValueError("Invalid broker request") from exc
        raise shared.TransientError from exc


class SpooltailBackend:
    def __init__(self, name: str, client: native.SpooltailClient, ws_url: str):
        self.name = name
        self.client = client
        self.ws_url = ws_url

    @_translate()
    async def ping(self) -> None:
        await self.client.ping()

    @_translate()
    async def stats(self) -> native.BrokerStats:
        return await self.client.stats()

    @_translate()
    async def claim(self, topic: str, group: str, *, lease_ms: int, wait_ms: int = 0) -> native.Lease | None:
        return await self.client.claim(topic, group, lease_ms=lease_ms, wait_ms=wait_ms)

    @_translate()
    async def settle(self, lease: native.Lease, action: shared.Action, *, delay_ms: int = 0) -> None:
        if action == shared.Action.DEFER and not hasattr(native.SettlementAction, "DEFER"):
            raise RuntimeError("Deferral requires a Spooltail client with DEFER support")
        await self.client.settle(lease, native.SettlementAction[action.name], delay_ms=delay_ms)

    async def abandon(self, lease: native.Lease) -> None:
        # The broker reclaims unfinished work on expiry.
        pass

    @_translate()
    async def publish(self, topic: str, event: dict[str, Any], *, lease: native.Lease | None = None) -> int:
        if topic == f"{self.name}.cancel":
            return await self.client.request_cancellation(
                f"{self.name}.tasks", event["task_id"], status_topic=f"{self.name}.status", cancel_topic=topic
            )
        return await self.client.publish(topic, event)

    @_translate()
    async def complete(
        self, lease: native.Lease, status_topic: str, event: dict[str, Any], *, finalization_id: str | None = None
    ) -> int:
        return await self.client.complete(lease, status_topic, event, finalization_id=finalization_id)

    @_translate()
    async def latest(self, topic: str, task_id: str) -> native.Record | None:
        return await self.client.latest(topic, task_id)

    @_translate()
    async def history(self, topic: str, task_id: str, *, after: str | None = None) -> list[native.Record]:
        return await self.client.history(topic, task_id, after=after)

    async def subscribe(self, topic: str, task_id: str, *, after: str | None = None) -> AsyncGenerator[native.Delivery]:
        async with _translate():
            async with aclosing(self.client.subscribe(topic, task_id, after=after)) as subscription:
                async for item in subscription:
                    yield item

    async def send_feedback(self, task_id: str, payload: dict[str, Any], *, feedback_id: str) -> int:
        try:
            async with SpooltailFeedbackSession(
                self.ws_url,
                task_topic=f"{self.name}.tasks",
                status_topic=f"{self.name}.status",
                feedback_topic=f"{self.name}.feedback",
            ) as session:
                return (await session.send_feedback(task_id, payload, feedback_id=feedback_id)).offset
        except SpooltailFeedbackError as exc:
            if exc.status == 404:
                raise shared.MissingTaskError from exc
            if exc.status == 409:
                raise shared.ConflictError from exc
            if exc.status == 400:
                raise ValueError("Invalid feedback") from exc
            raise shared.TransientError from exc

    @_translate()
    async def seal_feedback(
        self, lease: native.Lease, status_topic: str, feedback_topic: str, *, after: str | None
    ) -> str:
        return await self.client.seal_feedback(lease, status_topic, feedback_topic, after=after)
