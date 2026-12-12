"""Consumer configuration and on-demand RabbitMQ worker exports."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from typing import TYPE_CHECKING, Any

from .idempotency import IdempotencyBackend, InMemoryIdempotencyBackend
from .middleware import ConsumerMiddleware, MiddlewareChain

if TYPE_CHECKING:
    from .context import TaskContext, WorkflowContext
    from .lifecycle import AggregationWorkerRuntime, WorkerHeartbeat, stop_runtime
    from .task_consumer import (
        AggregationConsumer,
        AggregationHandler,
        FailureAction,
        LifecycleStatusConfig,
        RetryStatusConfig,
        TaskConsumer,
        TaskHandler,
    )
    from .workflow_consumer import WorkflowConsumer, WorkflowHandler


@dataclass(slots=True)
class RetryPolicy:
    max_retries: int = 3
    delay_ms: int = 30000
    retry_queue_suffix: str = ".retry"
    dead_letter_queue_suffix: str = ".dlq"
    retry_priority_step: int | None = None

    def __post_init__(self) -> None:
        if self.retry_priority_step is not None and self.retry_priority_step < 0:
            raise ValueError("retry_priority_step must be greater than or equal to 0")


# Spooltail workers share RetryPolicy without needing the RabbitMQ runtime.
_WORKER_MODULES = {
    "context": ("TaskContext", "WorkflowContext"),
    "lifecycle": ("AggregationWorkerRuntime", "WorkerHeartbeat", "stop_runtime"),
    "task_consumer": (
        "AggregationConsumer",
        "AggregationHandler",
        "FailureAction",
        "LifecycleStatusConfig",
        "RetryStatusConfig",
        "TaskConsumer",
        "TaskHandler",
    ),
    "workflow_consumer": ("WorkflowConsumer", "WorkflowHandler"),
}
_WORKER_EXPORTS = {name: module for module, names in _WORKER_MODULES.items() for name in names}


def __getattr__(name: str) -> Any:
    if name in _WORKER_MODULES:
        return import_module(f".{name}", __name__)
    module = _WORKER_EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(f".{module}", __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(globals().keys() | _WORKER_MODULES.keys() | _WORKER_EXPORTS.keys())


__all__ = [
    "AggregationConsumer",
    "AggregationHandler",
    "AggregationWorkerRuntime",
    "ConsumerMiddleware",
    "FailureAction",
    "IdempotencyBackend",
    "InMemoryIdempotencyBackend",
    "LifecycleStatusConfig",
    "MiddlewareChain",
    "RetryPolicy",
    "RetryStatusConfig",
    "TaskConsumer",
    "TaskContext",
    "TaskHandler",
    "WorkerHeartbeat",
    "WorkflowConsumer",
    "WorkflowContext",
    "WorkflowHandler",
    "stop_runtime",
]
