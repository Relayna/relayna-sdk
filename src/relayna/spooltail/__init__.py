"""Relayna task and FastAPI integration for the native Spooltail SDK."""

from ._cancellation import request_spooltail_cancellation
from ._feedback import SpooltailFeedback
from ._process import SpooltailProcessProfile
from .contracts import SpooltailCancellationMode, spooltail_task_event
from .fastapi import create_spooltail_status_router
from .feedback import (
    SpooltailFeedbackError,
    SpooltailFeedbackReceipt,
    SpooltailFeedbackSession,
    SpooltailFeedbackUncertain,
)
from .profiles import SpooltailCellProfile, SpooltailLocalProfile
from .worker import SpooltailTaskConsumer, SpooltailTaskContext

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
    "spooltail_task_event",
]
