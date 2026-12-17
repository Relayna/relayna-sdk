"""Ask about word count while a worker is formatting a title on a private broker."""

from __future__ import annotations

import asyncio
import os
from time import monotonic_ns
from uuid import uuid4

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from relayna_spooltail import FeedbackPendingError, SpooltailClient

from relayna.contracts import (
    ConversationDescriptor,
    ConversationSnapshot,
    InteractionCommand,
    InteractionDescriptor,
    InteractionMeta,
    InteractionRejected,
    RevisionUsage,
    StatusEventEnvelope,
    TaskEnvelope,
)
from relayna.spooltail import (
    SpooltailFeedback,
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    create_spooltail_status_router,
    request_spooltail_interaction,
)

TEXT = {"type": "object", "properties": {"text": {"type": "string", "minLength": 1}}, "required": ["text"]}
INTERACTION = InteractionDescriptor.model_validate(
    {
        "version": "1.0",
        "title": "Format a title",
        "input_schema": TEXT,
        "actions": [{"name": "message", "title": "Ask about word count", "input_schema": TEXT}],
    }
)
CONVERSATION = ConversationDescriptor(
    version="1.0",
    natural_language=True,
    strategy="live",
    streaming=True,
    revisions=True,
    side_effects="read_only",
    output="text",
)


async def demonstrate(target: str, websocket_url: str) -> list[StatusEventEnvelope]:
    service = f"title-{uuid4().hex}"
    topics = {
        "task_topic": f"{service}.tasks",
        "status_topic": f"{service}.status",
        "feedback_topic": f"{service}.feedback",
    }
    started, answered = asyncio.Event(), asyncio.Event()

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        state = InteractionMeta(revision=0, allowed_actions=["message"])
        text = task.payload["text"]
        cursor = None

        chunks: list[str] = []

        async def format_title():
            first, space, rest = text.title().partition(" ")
            yield first
            started.set()
            # Hold the demo open so the client can ask before formatting finishes.
            await answered.wait()
            if space:
                yield space + rest

        async def publish(chunk: str) -> None:
            chunks.append(chunk)
            await context.publish_partial(state=state, text="".join(chunks), sequence=len(chunks) - 1)

        async def answer(update: SpooltailFeedback) -> bool:
            nonlocal cursor
            try:
                command = context.validate_interaction(
                    update, descriptor=INTERACTION, conversation=CONVERSATION, state=state
                )
                if command.input["text"] != "How many words?":
                    raise InteractionRejected("unsupported_question")
            except InteractionRejected as exc:
                await context.publish_interaction_decision(
                    update, disposition="rejected", revision=0, reason=exc.reason
                )
            else:
                await context.reply(update, state=state, message=f"{len(text.split())} words")
                answered.set()
            cursor = update.feedback_id
            return False  # The answer leaves the formatting job and its revision intact.

        start = monotonic_ns()
        finished = await context.stream_with_feedback(format_title, on_chunk=publish, on_feedback=answer)
        assert finished
        usage = RevisionUsage(latency_ms=(monotonic_ns() - start) // 1_000_000)
        while True:
            try:
                await context.seal_feedback(after=cursor)
                break
            except FeedbackPendingError:
                for update in await context.feedback_history(after=cursor):
                    await answer(update)
        snapshot = ConversationSnapshot(task_id=task.task_id, content_revision=1, text="".join(chunks), usage=usage)
        await context.publish_snapshot(state=state, snapshot=snapshot)
        await context.publish_snapshot(state=state, snapshot=snapshot, status="completed")

    # This ASGI app is private to the example. A deployed service must authenticate the caller.
    async def authorize(request, task_id, command):
        return task_id == "title" and command["action"] == "message"

    async def deny_ws(websocket, task_id):
        return False

    async with asyncio.timeout(15), SpooltailClient(target, tls=False) as broker:
        app = FastAPI()
        app.include_router(
            create_spooltail_status_router(
                get_client=lambda: broker,
                service=service,
                spooltail_ws_url=websocket_url,
                interaction=INTERACTION,
                conversation=CONVERSATION,
                authorize_interaction=authorize,
                authorize_feedback=deny_ws,
                **topics,
            )
        )
        worker = SpooltailTaskConsumer(client=broker, handler=handle, **topics)
        async with AsyncClient(transport=ASGITransport(app), base_url="http://example") as http:
            submission = await http.post("/tasks", json={"task_id": "title", "payload": {"text": "a winter walk"}})
            submission.raise_for_status()
            async with asyncio.TaskGroup() as group:
                group.create_task(worker.run_once())
                await started.wait()
                question = InteractionCommand.message("m1", "How many words?", expected_revision=0)
                await request_spooltail_interaction(http, "title", question)
            history = await http.get("/history/title")
            history.raise_for_status()
            return [StatusEventEnvelope.model_validate(event) for event in history.json()["events"]]


if __name__ == "__main__":
    events = asyncio.run(
        demonstrate(
            os.environ.get("SPOOLTAIL_TARGET", "127.0.0.1:7443"),
            os.environ.get("SPOOLTAIL_WS_URL", "ws://127.0.0.1:7474/ws"),
        )
    )
    for event in events:
        print(event.status, event.message or event.result)
