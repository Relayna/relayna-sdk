"""Relayna task and FastAPI integration for the native Spooltail SDK."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

from ._feedback import SpooltailFeedback
from ._process import SpooltailProcessProfile
from .completion import wait_for_spooltail_task
from .contracts import SpooltailCancellationMode, spooltail_task_event
from .feedback import (
    SpooltailFeedbackError,
    SpooltailFeedbackReceipt,
    SpooltailFeedbackSession,
    SpooltailFeedbackUncertain,
)
from .profiles import SpooltailCellProfile, SpooltailLocalProfile
from .worker import SpooltailTaskConsumer, SpooltailTaskContext

if TYPE_CHECKING:
    from ._cancellation import request_spooltail_cancellation as request_spooltail_cancellation
    from ._interactions import request_spooltail_interaction as request_spooltail_interaction
    from .fastapi import create_spooltail_status_router as create_spooltail_status_router

_WEB_EXPORTS = {
    "create_spooltail_status_router": ".fastapi",
    "request_spooltail_cancellation": "._cancellation",
    "request_spooltail_interaction": "._interactions",
}


def __getattr__(name: str) -> Any:
    module = _WEB_EXPORTS.get(name)
    if module is None:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    value = getattr(import_module(module, __name__), name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(globals().keys() | _WEB_EXPORTS.keys())


__all__ = [
    "SpooltailCellProfile",
    "SpooltailCancellationMode",
    "SpooltailFeedback",
    "SpooltailFeedbackError",
    "SpooltailFeedbackReceipt",
    "SpooltailFeedbackSession",
    "SpooltailFeedbackUncertain",
    "SpooltailLocalProfile",
    "SpooltailProcessProfile",
    "SpooltailTaskConsumer",
    "SpooltailTaskContext",
    "create_spooltail_status_router",
    "request_spooltail_cancellation",
    "request_spooltail_interaction",
    "spooltail_task_event",
    "wait_for_spooltail_task",
]
