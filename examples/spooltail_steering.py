"""Generate a JSON report and change its title through Spooltail steering."""

from __future__ import annotations

import asyncio
import json
import os
from contextlib import aclosing
from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from relayna_spooltail import FeedbackPendingError, SpooltailClient

from relayna.contracts import TaskEnvelope
from relayna.spooltail import (
    SpooltailFeedbackSession,
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    spooltail_task_event,
)


def write_report_once(output_dir: Path, finalization_id: str, report: dict[str, object]) -> Path:
    """Publish a complete file once per finalization ID, including after a retry."""
    output_dir.mkdir(parents=True, exist_ok=True)
    artifact = output_dir / f"{sha256(finalization_id.encode()).hexdigest()}.json"
    content = (json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True) + "\n").encode()
    with TemporaryDirectory(dir=output_dir) as staging:
        staged_path = Path(staging) / "report.json"
        staged_path.write_bytes(content)
        try:
            os.link(staged_path, artifact)
        except FileExistsError:
            if artifact.read_bytes() != content:
                raise RuntimeError("Finalization ID already has a different report") from None
    return artifact


async def make_report(task: TaskEnvelope, context: SpooltailTaskContext, output_dir: Path) -> None:
    # This report can rebuild its state by replaying the retained inputs in order.
    title = task.payload["title"]
    values = task.payload["values"]
    cursor = None
    while True:
        while page := await context.feedback_history(after=cursor):
            for update in page:
                new_title = update.payload.get("title")
                if (
                    set(update.payload) == {"title"}
                    and isinstance(new_title, str)
                    and 1 <= len(new_title.strip()) <= 120
                ):
                    title = new_title.strip()
                    await context.publish_feedback_outcome(update.feedback_id, "applied")
                else:
                    await context.publish_feedback_outcome(update.feedback_id, "rejected", reason="invalid_title")
                cursor = update.feedback_id
        try:
            finalization_id = await context.seal_feedback(after=cursor)
        except FeedbackPendingError:
            # A sender won the race since the last history read. Resolve the new page before writing.
            continue
        break

    report = {"title": title, "count": len(values), "total": sum(values)}
    artifact = await asyncio.to_thread(write_report_once, output_dir, finalization_id, report)
    await context.publish_status(status="completed", result={"artifact": str(artifact), **report})


async def main() -> None:
    # Disposable topics let repeated demos use the same broker without competing for old work.
    scope = f"report-demo.{uuid4().hex}"
    task_topic, status_topic, feedback_topic = (f"{scope}.{suffix}" for suffix in ("tasks", "status", "feedback"))
    task = TaskEnvelope(task_id="report-1", payload={"title": "Metrics", "values": [3, 7, 11]})
    output_dir = Path(os.environ.get("RELAYNA_REPORT_DIR", "spooltail-reports"))
    feedback_sent = asyncio.Event()

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.publish_status(status="processing")
        # Give the demo sender a deterministic opportunity to steer the running task.
        await feedback_sent.wait()
        await make_report(task, context, output_dir)

    async with (
        asyncio.timeout(30),
        SpooltailClient(
            os.environ.get("SPOOLTAIL_TARGET", "127.0.0.1:7443"), tls=os.environ.get("SPOOLTAIL_TLS") == "on"
        ) as broker,
        SpooltailFeedbackSession(
            os.environ.get("SPOOLTAIL_WS_URL", "ws://127.0.0.1:7474/ws"),
            task_topic=task_topic,
            status_topic=status_topic,
            feedback_topic=feedback_topic,
        ) as session,
        aclosing(session.watch(task.task_id)) as progress,
    ):
        await broker.publish(task_topic, spooltail_task_event(task))
        worker = SpooltailTaskConsumer(
            client=broker,
            handler=handle,
            task_topic=task_topic,
            status_topic=status_topic,
            feedback_topic=feedback_topic,
            group="report-workers",
        )
        async with asyncio.TaskGroup() as running:
            running.create_task(worker.run_once())
            async for frame in progress:
                if frame["type"] == "ready":
                    continue
                if frame["type"] != "status":
                    raise RuntimeError(f"Progress stream stopped: {frame}")
                event = frame["data"]
                status = event["status"]
                if status == "processing" and not feedback_sent.is_set():
                    receipt = await session.send_feedback(
                        task.task_id, {"title": "Weekly metrics"}, feedback_id="title-1"
                    )
                    print(f"Broker accepted {receipt.feedback_id} at offset {receipt.offset}")
                    feedback_sent.set()
                elif status == "feedback":
                    print(json.dumps(event["meta"]["spooltail_feedback"]))
                elif status == "completed":
                    print(json.dumps(event["result"]))
                elif status in {"failed", "cancelled"}:
                    raise RuntimeError(f"Report did not complete: {event}")


if __name__ == "__main__":
    asyncio.run(main())
