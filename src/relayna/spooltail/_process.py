from __future__ import annotations

import asyncio
import json
import os
from contextlib import suppress
from dataclasses import KW_ONLY, dataclass
from math import isfinite
from pathlib import Path
from typing import TYPE_CHECKING

from .contracts import SpooltailCancellationMode

if TYPE_CHECKING:
    from ..contracts import TaskEnvelope
    from .worker import SpooltailTaskContext

_STOP_TIMEOUT_SECONDS = 5.0
_PROCESS_STATUS_META = "spooltail_process"


class _ProcessStopUnconfirmed(Exception):
    pass


@dataclass(frozen=True, slots=True)
class SpooltailProcessProfile:
    """Run a trusted task in one directly supervised POSIX process."""

    executable: str
    args: tuple[str, ...] = ()
    _: KW_ONLY
    timeout_seconds: float = 60.0

    def __post_init__(self) -> None:
        if os.name != "posix" or not Path(self.executable).is_absolute():
            raise ValueError("A Spooltail process profile requires POSIX and an absolute executable path")
        if not isfinite(self.timeout_seconds) or self.timeout_seconds <= 0:
            raise ValueError("The Spooltail process timeout must be finite and positive")

    async def __call__(self, task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        request = json.dumps(
            {"task_id": task.task_id, "attempt_id": context.attempt_id, "payload": task.payload},
            ensure_ascii=False,
            allow_nan=False,
        ).encode()
        await context.publish_status(status="processing", meta={_PROCESS_STATUS_META: True})

        # Keep startup observable if the lease is lost or cancellation arrives during spawning.
        startup = asyncio.create_task(
            asyncio.create_subprocess_exec(
                self.executable,
                *self.args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                env={},
            )
        )
        try:
            process = await asyncio.shield(startup)
        except asyncio.CancelledError:
            process = await startup
            await _interrupt(process, asyncio.create_task(process.communicate()), context._process_cancellation)
            raise
        except OSError:
            await context.publish_status(status="failed", message="Task process could not be started")
            return

        exchange = asyncio.create_task(process.communicate(request))
        try:
            output, _ = await asyncio.wait_for(asyncio.shield(exchange), timeout=self.timeout_seconds)
        except asyncio.CancelledError:
            await _interrupt(process, exchange, context._process_cancellation)
            raise
        except TimeoutError:
            await _kill_and_reap(process, exchange)
            await context.publish_status(status="failed", message="Task process timed out")
            return

        if process.returncode != 0:
            await context.publish_status(status="failed", message="Task process exited unsuccessfully")
            return
        try:
            result = json.loads(output)
            if not isinstance(result, dict):
                raise ValueError("Expected a JSON object")
        except ValueError:
            await context.publish_status(status="failed", message="Task process returned an invalid result")
            return
        await context.publish_status(status="completed", result=result)


async def _interrupt(
    process: asyncio.subprocess.Process,
    exchange: asyncio.Task[tuple[bytes, bytes]],
    cancellation: tuple[SpooltailCancellationMode, float] | None,
) -> None:
    mode, grace_seconds = cancellation or ("hard", 0.0)
    if mode != "hard":
        try:
            with suppress(ProcessLookupError):
                process.terminate()
            await asyncio.wait_for(asyncio.shield(exchange), timeout=grace_seconds if mode == "auto" else None)
            return
        except asyncio.CancelledError:
            await _kill_and_reap(process, exchange)
            raise
        except TimeoutError:
            pass
        except OSError as exc:
            exchange.cancel()
            await asyncio.gather(exchange, return_exceptions=True)
            raise _ProcessStopUnconfirmed from exc
    await _kill_and_reap(process, exchange)


async def _kill_and_reap(process: asyncio.subprocess.Process, exchange: asyncio.Task[tuple[bytes, bytes]]) -> None:
    try:
        with suppress(ProcessLookupError):
            process.kill()
        reap = asyncio.create_task(asyncio.wait_for(asyncio.shield(exchange), timeout=_STOP_TIMEOUT_SECONDS))
        try:
            await asyncio.shield(reap)
        except asyncio.CancelledError:
            # A lost lease must not abandon a force-stop already in progress.
            await reap
            raise
    except OSError as exc:
        exchange.cancel()
        await asyncio.gather(exchange, return_exceptions=True)
        raise _ProcessStopUnconfirmed from exc
