"""Shared Bridge configuration and delivery rules."""

from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from math import isfinite
from typing import Any, Literal

from ..consumer import RetryPolicy
from ..contracts import InteractionDescriptor, TaskEnvelope
from ..service import RelaynaService, ServiceContext


class BridgeFailure(Exception):
    """Only SDK-defined codes may cross the upstream boundary."""

    def __init__(self, code: str, *, retryable: bool = False):
        super().__init__(code)
        self.code = code
        self.retryable = retryable


def validate_worker(timeout_seconds: float, lease_ms: int, retry_policy: RetryPolicy | None) -> None:
    if type(timeout_seconds) not in (int, float) or not isfinite(timeout_seconds) or timeout_seconds <= 0:
        raise ValueError("timeout_seconds must be positive and finite")
    if type(lease_ms) is not int or not 1 <= lease_ms <= 3_600_000:
        raise ValueError("lease_ms must be between 1 and 3600000")
    if retry_policy is not None and (
        type(retry_policy.max_retries) is not int
        or retry_policy.max_retries < 0
        or type(retry_policy.delay_ms) is not int
        or not 0 <= retry_policy.delay_ms <= 3_600_000
        or retry_policy.retry_priority_step is not None
    ):
        raise ValueError("Invalid portable retry policy")


def task_arguments(service: RelaynaService, task: TaskEnvelope) -> dict[str, Any]:
    descriptor = service.descriptor
    if task.service is not None and task.service != service.name:
        raise ValueError
    descriptor.validate_submission(task.task_id, task.payload)
    # The envelope may also have parent lineage. Only map declared inputs.
    return {k: v for k, v in task.payload.items() if k in descriptor.input_schema.properties}


def require_deferral(service: RelaynaService) -> None:
    if service.profile.backend == "spooltail":
        import relayna_spooltail as native  # ty: ignore[unresolved-import]

        if not hasattr(native.SettlementAction, "DEFER") or not hasattr(native.Lease, "deferrals"):
            raise RuntimeError("Deferral requires a Spooltail broker and client with DEFER (0.1.0)")


class ReadService:
    def __init__(
        self,
        *,
        name: str,
        descriptor: InteractionDescriptor | dict[str, Any],
        side_effects: Literal["read_only"],
        backend: str | None,
        cancellation: bool,
        retry_policy: RetryPolicy | None,
        timeout_seconds: float,
        lease_ms: int,
        spooltail_tls: bool,
    ):
        if side_effects != "read_only":
            raise ValueError("Bridge requires an operation safe to repeat")
        validate_worker(timeout_seconds, lease_ms, retry_policy)
        self._timeout = timeout_seconds
        self.service = RelaynaService(
            name=name,
            descriptor=descriptor,
            mode="standard",
            backend=backend,
            side_effects=side_effects,
            cancellation=cancellation,
            retry_policy=retry_policy,
            lease_ms=lease_ms,
            spooltail_tls=spooltail_tls,
        )


class ReadBridge(ReadService, ABC):
    @abstractmethod
    async def _call(self, arguments: dict[str, Any]) -> str: ...

    async def handle(self, task: TaskEnvelope, context: ServiceContext) -> None:
        """Run as a RelaynaService handler. The worker owns retry and settlement."""
        try:
            arguments = task_arguments(self.service, task)
        except ValueError:
            await context.publish_status(status="failed", meta={"bridge": {"code": "invalid_input"}})
            return

        await context.publish_status(status="running", meta={"bridge": {"phase": "requesting"}})
        try:
            async with asyncio.timeout(self._timeout):
                text = await self._call(arguments)
        except TimeoutError:
            failure = BridgeFailure("timeout", retryable=True)
        except BridgeFailure as exc:
            failure = exc
        else:
            await context.publish_status(status="completed", result={"text": text})
            return

        # Leave the upstream exception context before asking the worker to retry.
        if failure.retryable and context.retry_attempt < context.max_retries:
            raise BridgeFailure(failure.code, retryable=True)
        await context.publish_status(status="failed", meta={"bridge": {"code": failure.code}})
