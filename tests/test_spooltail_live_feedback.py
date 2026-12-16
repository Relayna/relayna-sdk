from __future__ import annotations

import asyncio
import json
import os
import socket
from collections.abc import AsyncIterator
from contextlib import aclosing, asynccontextmanager, suppress
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi import FastAPI, WebSocket
from httpx import AsyncClient
from websockets.asyncio.client import connect

from relayna.contracts import TaskEnvelope
from relayna.spooltail import (
    SpooltailFeedbackError,
    SpooltailFeedbackSession,
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    create_spooltail_status_router,
    spooltail_task_event,
    wait_for_spooltail_task,
)

_TARGET = os.environ.get("SPOOLTAIL_TEST_TARGET")
_BROKER_WS = os.environ.get("SPOOLTAIL_TEST_WS_URL")
_BROKER_BINARY = os.environ.get("SPOOLTAIL_TEST_BROKER_BINARY")


@asynccontextmanager
async def _serve(app: FastAPI) -> AsyncIterator[str]:
    uvicorn = pytest.importorskip("uvicorn")

    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        host, port = listener.getsockname()
        server = uvicorn.Server(uvicorn.Config(app, lifespan="off", log_level="warning", timeout_graceful_shutdown=2))
        serving = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            while not server.started:
                if serving.done():
                    await serving
                    raise RuntimeError("Feedback test service did not start")
                await asyncio.sleep(0.01)
            yield f"{host}:{port}"
        finally:
            server.should_exit = True
            await serving


@pytest.mark.skipif(not (_TARGET and _BROKER_WS), reason="requires a live Spooltail broker with WebSocket control")
@pytest.mark.asyncio
async def test_live_parent_replaces_waiting_child_after_feedback() -> None:
    from relayna_spooltail import SpooltailClient

    assert _TARGET is not None and _BROKER_WS is not None
    scope = uuid4().hex
    parents, children, status, feedback = (f"{scope}.{name}" for name in ("parents", "children", "status", "feedback"))
    waiting = asyncio.Event()
    replaced = asyncio.Event()

    async with (
        asyncio.timeout(5),
        SpooltailClient(_TARGET, tls=False) as client,
        SpooltailFeedbackSession(
            _BROKER_WS, task_topic=parents, status_topic=status, feedback_topic=feedback
        ) as session,
    ):

        async def submit_child(revision: int) -> str:
            task_id = f"page-{revision}"
            await client.publish(
                children, spooltail_task_event(TaskEnvelope(task_id=task_id, payload={"revision": revision}))
            )
            return task_id

        async def aggregate(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
            initial = await submit_child(1)
            async with aclosing(context.feedback()) as updates, asyncio.TaskGroup() as watches:
                obsolete = watches.create_task(wait_for_spooltail_task(client, status, initial))
                waiting.set()
                update = await anext(updates)
                obsolete.cancel()
                with suppress(asyncio.CancelledError):
                    await obsolete
                replacement = await submit_child(update.payload["revision"])
                replaced.set()
                selected = await wait_for_spooltail_task(client, status, replacement)
            await context.publish_status(status="completed", result=selected.result)

        async def translate(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
            await context.publish_status(status="completed", result=task.payload)

        parent = SpooltailTaskConsumer(
            client=client, handler=aggregate, task_topic=parents, status_topic=status, feedback_topic=feedback
        )
        child = SpooltailTaskConsumer(client=client, handler=translate, task_topic=children, status_topic=status)
        await client.publish(parents, spooltail_task_event(TaskEnvelope(task_id="parent")))
        async with asyncio.TaskGroup() as group:
            aggregate_once = group.create_task(parent.run_once())
            await waiting.wait()
            await session.send_feedback("parent", {"revision": 2}, feedback_id="revision-2")
            await replaced.wait()
            assert await child.run_once()
            assert await child.run_once()
        assert aggregate_once.result()
        terminal = await wait_for_spooltail_task(client, status, "parent")
        assert terminal.result == {"revision": 2}


@pytest.mark.skipif(not (_TARGET and _BROKER_WS), reason="requires a live Spooltail broker with WebSocket control")
@pytest.mark.asyncio
async def test_live_feedback_survives_disconnect_and_worker_reclaim(tmp_path: Path) -> None:
    from relayna_spooltail import SpooltailClient

    assert _TARGET is not None and _BROKER_WS is not None
    scope = uuid4().hex
    task_topic, status_topic, feedback_topic = f"{scope}.tasks", f"{scope}.status", f"{scope}.feedback"
    task_id = "task"
    checkpoint = tmp_path / "checkpoint"
    checkpointed = asyncio.Event()
    application_order = []

    async def authorize(websocket: WebSocket, requested_task: str) -> bool:
        return websocket.headers.get("authorization") == "Bearer tenant-a" and requested_task == task_id

    async def initial_handler(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.publish_status(status="processing")
        async with aclosing(context.feedback()) as updates:
            retained = await anext(updates)
            assert retained.feedback_id == "F0" and retained.payload == {"term": "livre"}
            application_order.append(retained.feedback_id)
            await context.publish_feedback_outcome(retained.feedback_id, "applied", revision=1)
            checkpoint.write_text(retained.feedback_id)
            checkpointed.set()
            await asyncio.Future()

    async def replacement_handler(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        assert context.redelivered
        async with aclosing(context.feedback(after=checkpoint.read_text())) as updates:
            first = await anext(updates)
            assert first.feedback_id == "F1" and first.payload == {"term": "bibliothèque"}
            application_order.append(first.feedback_id)
            await context.publish_feedback_outcome(first.feedback_id, "applied", revision=2)
            second = await anext(updates)
            assert second.feedback_id == "F2" and second.payload == {"term": 42}
            await context.publish_feedback_outcome(second.feedback_id, "rejected", reason="invalid_term")
            checkpoint.write_text(second.feedback_id)

    async with asyncio.timeout(15), SpooltailClient(_TARGET, tls=False) as broker:
        app = FastAPI()
        app.include_router(
            create_spooltail_status_router(
                get_client=lambda: broker,
                task_topic=task_topic,
                status_topic=status_topic,
                service="translation",
                feedback_topic=feedback_topic,
                spooltail_ws_url=_BROKER_WS,
                authorize_feedback=authorize,
            )
        )
        worker_options = {
            "client": broker,
            "task_topic": task_topic,
            "status_topic": status_topic,
            "feedback_topic": feedback_topic,
            "lease_ms": 500,
        }
        initial = SpooltailTaskConsumer(handler=initial_handler, **worker_options)
        replacement = SpooltailTaskConsumer(handler=replacement_handler, **worker_options)

        async def reclaim() -> None:
            while not await replacement.run_once():
                await asyncio.sleep(0.025)

        async with _serve(app) as host, AsyncClient(base_url=f"http://{host}") as http, asyncio.TaskGroup() as workers:
            url = f"ws://{host}/tasks/{task_id}/feedback/ws"
            topics = {"task_topic": task_topic, "status_topic": status_topic, "feedback_topic": feedback_topic}
            headers = {"authorization": "Bearer tenant-a", "origin": f"http://{host}"}
            assert (
                await http.post("/tasks", json={"task_id": task_id, "payload": {"document": "book"}})
            ).status_code == 202

            async with SpooltailFeedbackSession(url, **topics) as unauthorized:
                with pytest.raises(SpooltailFeedbackError) as denied:
                    await unauthorized.send_feedback(task_id, {"term": "unauthorized"})
                assert denied.value.status == 403

            async with (
                SpooltailFeedbackSession(url, headers=headers, **topics) as session,
                aclosing(session.watch(task_id)) as progress,
            ):
                assert (await anext(progress))["type"] == "ready"
                assert (await session.send_feedback(task_id, {"term": "livre"}, feedback_id="F0")).feedback_id == "F0"
                first_attempt = workers.create_task(initial.run_once())
                assert (await anext(progress))["data"]["status"] == "processing"
                first_outcome = (await anext(progress))["data"]
                assert first_outcome["meta"]["spooltail_feedback"]["feedback_id"] == "F0"
                status_cursor = first_outcome["event_id"]
                await checkpointed.wait()

            # Leave the socket without reading the control receipt after the broker commits F1.
            async with connect(url, additional_headers=headers) as socket_connection:
                await socket_connection.send(
                    json.dumps({"op": "subscribe", "topic": status_topic, "task_id": task_id, "after": status_cursor})
                )
                assert json.loads(await socket_connection.recv())["type"] == "ready"
                await socket_connection.send(
                    json.dumps(
                        {
                            "op": "send_control",
                            "task_topic": task_topic,
                            "status_topic": status_topic,
                            "control_topic": feedback_topic,
                            "task_id": task_id,
                            "feedback_id": "F1",
                            "payload": {"term": "bibliothèque"},
                        }
                    )
                )
                while True:
                    committed = await broker.latest(feedback_topic, task_id)
                    if committed is not None and committed.event["event_id"] == "F1":
                        break
                    await asyncio.sleep(0.01)

            first_attempt.cancel()
            with pytest.raises(asyncio.CancelledError):
                await first_attempt

            async with (
                SpooltailFeedbackSession(url, headers=headers, **topics) as resumed,
                aclosing(resumed.watch(task_id, after=status_cursor)) as progress,
            ):
                assert (await anext(progress))["type"] == "ready"
                receipt = await resumed.send_feedback(task_id, {"term": "bibliothèque"}, feedback_id="F1")
                assert receipt.offset == committed.offset
                with pytest.raises(SpooltailFeedbackError) as conflict:
                    await resumed.send_feedback(task_id, {"term": "changed"}, feedback_id="F1")
                assert conflict.value.status == 409
                await resumed.send_feedback(task_id, {"term": 42}, feedback_id="F2")

                workers.create_task(reclaim())
                frames = [frame["data"] async for frame in progress]
                assert [frame["status"] for frame in frames] == ["feedback", "feedback", "completed"]
                outcomes = [frame["meta"]["spooltail_feedback"] for frame in frames[:2]]
                assert outcomes == [
                    {"feedback_id": "F1", "disposition": "applied", "revision": 2},
                    {"feedback_id": "F2", "disposition": "rejected", "reason": "invalid_term"},
                ]
                assert frames[0]["attempt_id"] != first_outcome["attempt_id"]
                with pytest.raises(SpooltailFeedbackError) as terminal:
                    await resumed.send_feedback(task_id, {"term": "too late"}, feedback_id="F3")
                assert terminal.value.status == 409
                async with aclosing(resumed.watch(task_id, after="unknown-cursor")) as gapped:
                    assert (await anext(gapped))["type"] == "gap"

            history = (await http.get(f"/history/{task_id}")).json()["events"]
            assert history[-3:] == frames
            assert (await http.get(f"/status/{task_id}")).json()["event"] == frames[-1]
            sse = (await http.get(f"/events/{task_id}", headers={"Last-Event-ID": status_cursor})).text
            assert [
                json.loads(line.removeprefix("data: ")) for line in sse.splitlines() if line.startswith("data: ")
            ] == [
                {},
                *frames,
            ]
            assert checkpoint.read_text() == "F2"
            assert application_order == ["F0", "F1"]


@asynccontextmanager
async def _disposable_broker(binary: str, data_dir: Path, *, wake: bool = False) -> AsyncIterator[tuple[str, str]]:
    env = {key: value for key, value in os.environ.items() if not key.startswith("SPOOLTAIL_")}
    if wake:
        env["SPOOLTAIL_WAKE_DEFERRED"] = "1"
    process = await asyncio.create_subprocess_exec(
        binary,
        env=env
        | {
            "SPOOLTAIL_DATA": str(data_dir),
            "SPOOLTAIL_LISTEN": "127.0.0.1:0",
            "SPOOLTAIL_GRPC_LISTEN": "127.0.0.1:0",
            "SPOOLTAIL_GRPC_TLS": "off",
        },
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.STDOUT,
    )
    try:
        assert process.stdout is not None
        grpc_address = http_address = None
        startup = []
        while grpc_address is None or http_address is None:
            line = await process.stdout.readline()
            if not line:
                raise RuntimeError(f"Disposable broker did not start: {''.join(startup)}")
            decoded = line.decode(errors="replace")
            startup.append(decoded)
            if decoded.startswith("Listening "):
                http_address = decoded.split()[1]
            if decoded.startswith("gRPC listening on http://"):
                grpc_address = decoded.strip().removeprefix("gRPC listening on http://")
        yield grpc_address, f"ws://{http_address}/ws"
    finally:
        if process.returncode is None:
            with suppress(ProcessLookupError):
                process.kill()
        await process.communicate()


@pytest.mark.skipif(not _BROKER_BINARY, reason="requires SPOOLTAIL_TEST_BROKER_BINARY for disposable broker restart")
@pytest.mark.asyncio
async def test_feedback_and_receipts_survive_an_abrupt_broker_restart(tmp_path: Path) -> None:
    from relayna_spooltail import CursorGapError, SpooltailClient

    assert _BROKER_BINARY is not None
    binary = str(Path(_BROKER_BINARY).resolve())
    data_dir = tmp_path / "broker"
    checkpoint = tmp_path / "checkpoint"
    task_id = "task"
    task = TaskEnvelope(task_id=task_id)
    task_topic, status_topic, feedback_topic = "work", "status", "feedback"
    topics = {"task_topic": task_topic, "status_topic": status_topic, "feedback_topic": feedback_topic}
    awaiting_live = asyncio.Event()

    async with asyncio.timeout(15):
        async with (
            _disposable_broker(binary, data_dir) as endpoints,
            SpooltailClient(endpoints[0], tls=False) as broker,
            SpooltailFeedbackSession(endpoints[1], **topics) as session,
        ):
            await broker.publish(task_topic, spooltail_task_event(task))
            lease = await broker.claim(task_topic, "relayna.workers", lease_ms=500)
            assert lease is not None
            await session.send_feedback(task_id, {"term": "livre"}, feedback_id="F1")
            context = SpooltailTaskContext(
                broker, status_topic, task, generation=lease.generation, max_retries=0, feedback_topic=feedback_topic
            )
            [handled] = await context.feedback_history()
            assert handled.feedback_id == "F1" and handled.payload == {"term": "livre"}
            await context.publish_feedback_outcome(handled.feedback_id, "applied", revision=1)
            checkpoint.write_text(handled.feedback_id)
            receipt = await session.send_feedback(task_id, {"term": "bibliothèque"}, feedback_id="F2")

        async with (
            _disposable_broker(binary, data_dir) as endpoints,
            SpooltailClient(endpoints[0], tls=False) as restored,
            SpooltailFeedbackSession(endpoints[1], **topics) as session,
        ):
            assert await session.send_feedback(task_id, {"term": "bibliothèque"}, feedback_id="F2") == receipt

            async def resume(work: TaskEnvelope, context: SpooltailTaskContext) -> None:
                assert context.redelivered
                with pytest.raises(CursorGapError) as gap:
                    await context.feedback_history(after="unknown-feedback")
                assert gap.value.earliest_event_id == "F1"
                [retained] = await context.feedback_history(after=checkpoint.read_text())
                assert retained.feedback_id == "F2" and retained.payload == {"term": "bibliothèque"}
                await context.publish_feedback_outcome(retained.feedback_id, "applied", revision=2)
                checkpoint.write_text(retained.feedback_id)
                assert await context.feedback_history(after=retained.feedback_id) == []

                async with aclosing(context.feedback(after=retained.feedback_id)) as updates:
                    awaiting_live.set()
                    live = await anext(updates)
                    assert live.feedback_id == "F3" and live.payload == {"term": "chapitre"}
                    await context.publish_feedback_outcome(live.feedback_id, "applied", revision=3)
                    checkpoint.write_text(live.feedback_id)

            replacement = SpooltailTaskConsumer(client=restored, handler=resume, **topics)

            async def reclaim() -> None:
                while not await replacement.run_once():
                    await asyncio.sleep(0.025)

            async with asyncio.TaskGroup() as workers:
                workers.create_task(reclaim())
                await awaiting_live.wait()
                await session.send_feedback(task_id, {"term": "chapitre"}, feedback_id="F3")

            history = [record.event for record in await restored.history(status_topic, task_id)]
            assert [event["status"] for event in history] == ["feedback", "feedback", "feedback", "completed"]
            assert [event["meta"]["spooltail_feedback"]["feedback_id"] for event in history[:-1]] == ["F1", "F2", "F3"]
            assert checkpoint.read_text() == "F3"


@pytest.mark.skipif(not _BROKER_BINARY, reason="requires a disposable Spooltail broker with feedback sealing")
@pytest.mark.asyncio
async def test_feedback_seal_survives_restart_and_lease_reassignment(tmp_path: Path) -> None:
    native = pytest.importorskip("relayna_spooltail")
    if not hasattr(native.SpooltailClient, "seal_feedback"):
        pytest.skip("native Spooltail client does not support feedback sealing")

    assert _BROKER_BINARY is not None
    binary = str(Path(_BROKER_BINARY).resolve())
    data_dir = tmp_path / "broker"
    task_id = "task"
    topics = {"task_topic": "work", "status_topic": "status", "feedback_topic": "feedback"}
    sealed = asyncio.get_running_loop().create_future()

    async with asyncio.timeout(15):
        async with (
            _disposable_broker(binary, data_dir) as endpoints,
            native.SpooltailClient(endpoints[0], tls=False) as broker,
            SpooltailFeedbackSession(endpoints[1], **topics) as session,
        ):
            await broker.publish("work", spooltail_task_event(TaskEnvelope(task_id=task_id)))
            receipt = await session.send_feedback(task_id, {"term": "livre"}, feedback_id="F1")

            async def first_attempt(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
                with pytest.raises(native.FeedbackPendingError):
                    await context.seal_feedback()
                [update] = await context.feedback_history()
                await context.publish_feedback_outcome(update.feedback_id, "applied")
                sealed.set_result(await context.seal_feedback(after=update.feedback_id))
                await asyncio.Future()

            worker = SpooltailTaskConsumer(client=broker, handler=first_attempt, lease_ms=500, **topics)
            attempt = asyncio.create_task(worker.run_once())
            try:
                done, _ = await asyncio.wait((attempt, sealed), return_when=asyncio.FIRST_COMPLETED)
                if attempt in done:
                    await attempt
                    pytest.fail("The work attempt ended before sealing feedback")
                finalization_id = await sealed
                assert await session.send_feedback(task_id, {"term": "livre"}, feedback_id="F1") == receipt
                with pytest.raises(SpooltailFeedbackError) as rejected:
                    await session.send_feedback(task_id, {"term": "nouveau"}, feedback_id="F2")
                assert rejected.value.status == 409
            finally:
                attempt.cancel()
                await asyncio.gather(attempt, return_exceptions=True)

        async with (
            _disposable_broker(binary, data_dir) as endpoints,
            native.SpooltailClient(endpoints[0], tls=False) as restarted,
        ):

            async def resume(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
                assert context.redelivered
                assert await context.seal_feedback(after="F1") == finalization_id

            replacement = SpooltailTaskConsumer(client=restarted, handler=resume, **topics)
            while not await replacement.run_once():
                await asyncio.sleep(0.025)
            assert (await restarted.latest("status", task_id)).event["status"] == "completed"


@pytest.mark.skipif(not _BROKER_BINARY, reason="requires a disposable Spooltail broker with DEFER")
@pytest.mark.asyncio
@pytest.mark.parametrize("wake", [False, True] if os.environ.get("SPOOLTAIL_TEST_WAKE_DEFERRED") == "1" else [False])
async def test_interaction_receipt_reclaim_decision_and_seal(tmp_path: Path, wake: bool) -> None:
    from httpx import ASGITransport

    from relayna.contracts import InteractionDescriptor, InteractionMeta, InteractionQuestion

    native = pytest.importorskip("relayna_spooltail")
    if not hasattr(native.SettlementAction, "DEFER"):
        pytest.skip("native client does not support deferral")
    assert _BROKER_BINARY is not None
    descriptor = InteractionDescriptor.model_validate(
        {
            "version": "1.0",
            "title": "Translation",
            "input_schema": {"type": "object"},
            "actions": [
                {
                    "name": "answer",
                    "title": "Answer",
                    "input_schema": {
                        "type": "object",
                        "properties": {"answer": {"type": "string"}},
                        "required": ["answer"],
                    },
                }
            ],
        }
    )
    state = InteractionMeta(
        revision=0, allowed_actions=["answer"], question=InteractionQuestion(id="q1", prompt="Which bank?")
    )
    topics = {
        "task_topic": "translate.tasks",
        "status_topic": "translate.status",
        "feedback_topic": "translate.feedback",
    }
    command = {
        "interaction_id": "reply-1",
        "action": "answer",
        "input": {"answer": "riverbank"},
        "question_id": "q1",
        "expected_revision": 0,
    }
    path = "/tasks/task/interactions"

    async def authorize(request, task_id, payload):
        return task_id == "task" and request.headers.get("authorization") == "Bearer demo"

    async def deny_ws(websocket, task_id):
        return False

    async def handle(task, context):
        assert context.retry_attempt == 0
        if not context.redelivered:
            await context.publish_interaction(status="waiting_for_input", state=state)
            await context.defer(delay_ms=60_000 if wake else 20)
            return
        assert context.deferrals == 1
        [update] = await context.feedback_history()
        assert update.payload == command
        accepted = context.validate_interaction(update, descriptor=descriptor, state=state)
        assert accepted.input == command["input"]
        await context.publish_interaction_decision(update, disposition="applied", revision=1)
        await context.seal_feedback(after=update.feedback_id)
        await context.publish_interaction(status="completed", state=InteractionMeta(revision=1))

    async with (
        asyncio.timeout(15),
        _disposable_broker(_BROKER_BINARY, tmp_path / "journal", wake=wake) as endpoints,
        native.SpooltailClient(endpoints[0], tls=False) as broker,
    ):
        app = FastAPI()
        app.include_router(
            create_spooltail_status_router(
                get_client=lambda: broker,
                service="translate",
                spooltail_ws_url=endpoints[1],
                authorize_feedback=deny_ws,
                interaction=descriptor,
                authorize_interaction=authorize,
                **topics,
            )
        )
        worker = SpooltailTaskConsumer(client=broker, handler=handle, **topics)
        async with AsyncClient(transport=ASGITransport(app), base_url="http://service") as http:
            assert (await http.post("/tasks", json={"task_id": "task", "payload": {}})).status_code == 202
            assert await worker.run_once()
            assert (await http.post(path, json=command)).status_code == 403
            http.headers["authorization"] = "Bearer demo"
            first = await http.post(path, json=command)
            assert first.status_code == 202
            assert first.json() == {
                "task_id": "task",
                "interaction_id": "reply-1",
                "status": "received",
                "offset": first.json()["offset"],
            }
            assert (await http.post(path, json=command | {"input": {"answer": "other"}})).status_code == 409
            while not await worker.run_once():
                await asyncio.sleep(0.01)
            retry = await http.post(path, json=command)
            assert retry.status_code == 202 and retry.json() == first.json()
            assert (await http.post(path, json=command | {"interaction_id": "reply-2"})).status_code == 409
            history = (await http.get("/history/task")).json()["events"]
            assert [event["status"] for event in history] == ["waiting_for_input", "feedback", "completed"]
            assert (await http.get("/status/task")).json()["event"] == history[-1]
            stream = await http.get("/events/task", headers={"Last-Event-ID": history[0]["event_id"]})
            assert "riverbank" not in stream.text
            assert [json.loads(line[6:]) for line in stream.text.splitlines() if line.startswith("data: ")] == [
                {},
                *history[1:],
            ]


@pytest.mark.skipif(not _BROKER_BINARY, reason="requires a disposable Spooltail broker")
@pytest.mark.asyncio
async def test_conversation_example_answers_during_pending_work(tmp_path: Path) -> None:
    import runpy

    from relayna.contracts import ConversationSnapshot

    pytest.importorskip("relayna_spooltail")
    assert _BROKER_BINARY is not None
    example = runpy.run_path(str(Path(__file__).parents[1] / "examples/spooltail_conversation.py"))
    async with _disposable_broker(_BROKER_BINARY, tmp_path / "journal") as endpoints:
        partial, reply, prefix, draft, complete = await example["demonstrate"](*endpoints)
    assert partial.conversation.partial is True and partial.result == {"text": "A"}
    assert reply.message == "3 words" and reply.conversation.reply_to == "m1"
    assert all(event.meta["interaction"]["revision"] == 0 for event in (partial, reply, prefix, draft, complete))
    assert prefix.conversation.sequence == 1 and prefix.result == {"text": "A Winter Walk"}
    assert all(event.revision_usage is None for event in (partial, reply, prefix))
    assert complete.status == "completed" and draft.status == "running"
    assert complete.revision_usage.latency_ms >= 0
    assert ConversationSnapshot.from_event(complete) == ConversationSnapshot.from_event(draft)
    assert ConversationSnapshot.from_event(complete) == ConversationSnapshot(
        task_id="title", content_revision=1, text="A Winter Walk", usage=complete.revision_usage
    )


@pytest.mark.skipif(not _BROKER_BINARY, reason="requires a disposable Spooltail broker with cancellation")
@pytest.mark.asyncio
async def test_live_stream_cancel_reaches_child_during_blocked_provider_read(tmp_path: Path) -> None:
    native = pytest.importorskip("relayna_spooltail")
    assert _BROKER_BINARY is not None
    started, closed = asyncio.Event(), asyncio.Event()
    async with (
        asyncio.timeout(10),
        _disposable_broker(_BROKER_BINARY, tmp_path / "journal") as endpoints,
        native.SpooltailClient(endpoints[0], tls=False) as broker,
    ):
        await broker.publish("work", spooltail_task_event(TaskEnvelope(task_id="parent")))
        await broker.publish("children", spooltail_task_event(TaskEnvelope(task_id="child")))

        async def handle(task, context):
            async def cancel_child():
                await broker.request_cancellation("children", "child", status_topic="status", cancel_topic="cancel")

            async def source():
                context.register_downstream(cancel_child)
                try:
                    yield "prefix"
                    started.set()
                    await asyncio.Future()
                finally:
                    closed.set()

            async def publish(chunk):
                await context.publish_status(status="running", result={"text": chunk})

            async def decide(update):
                pytest.fail("Cancellation must remain separate from feedback")

            await context.stream_with_feedback(source, on_chunk=publish, on_feedback=decide)

        worker = SpooltailTaskConsumer(
            client=broker,
            handler=handle,
            task_topic="work",
            status_topic="status",
            feedback_topic="feedback",
            cancel_topic="cancel",
            cancel_check_seconds=None,
        )
        async with asyncio.TaskGroup() as group:
            group.create_task(worker.run_once())
            await started.wait()
            await broker.request_cancellation("work", "parent", status_topic="status", cancel_topic="cancel")

        assert closed.is_set()
        assert (await broker.latest("cancel", "child")).event["event_id"] == "cancel"
        assert [row.event["status"] for row in await broker.history("status", "parent")] == ["running", "cancelled"]
