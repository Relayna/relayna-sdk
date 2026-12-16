from __future__ import annotations

import asyncio
import sys
from collections.abc import AsyncGenerator
from contextlib import aclosing
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from relayna.contracts import TaskEnvelope
from relayna.spooltail import SpooltailCellProfile, SpooltailFeedback, SpooltailTaskConsumer, SpooltailTaskContext


class _CursorGap(Exception):
    earliest_event_id = "F2"


class _StaleLease(Exception):
    pass


class _FeedbackPending(Exception):
    pass


def _delivery(feedback_id: str) -> SimpleNamespace:
    return SimpleNamespace(
        kind="status",
        event_id=feedback_id,
        data={"task_id": "task", "event_id": feedback_id, "payload": {"revision": feedback_id}},
    )


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> AsyncMock:
    sdk = SimpleNamespace(
        SettlementAction=SimpleNamespace(RENEW="renew"),
        StaleLeaseError=_StaleLease,
        FeedbackPendingError=_FeedbackPending,
    )
    monkeypatch.setitem(sys.modules, "relayna_spooltail", sdk)
    connection = AsyncMock()
    connection.latest.return_value = None
    connection.claim.return_value = SimpleNamespace(
        generation=1, record=SimpleNamespace(event={"task_id": "task", "correlation_id": "request"})
    )
    return connection


@pytest.mark.parametrize("topic", ["", "work", "events", "cancel"])
def test_feedback_topic_must_be_distinct(client: AsyncMock, topic: str) -> None:
    with pytest.raises(ValueError, match="distinct feedback topic"):
        SpooltailTaskConsumer(
            client=client,
            handler=AsyncMock(),
            task_topic="work",
            status_topic="events",
            cancel_topic="cancel",
            feedback_topic=topic,
        )


def test_cell_profile_does_not_advertise_a_feedback_channel(client: AsyncMock) -> None:
    with pytest.raises(ValueError, match="feedback"):
        SpooltailTaskConsumer(
            client=client,
            profile=SpooltailCellProfile("/path/to/cell", "image"),
            feedback_topic="feedback",
        )


@pytest.mark.asyncio
async def test_worker_replays_then_follows_feedback_and_publishes_nonterminal_outcomes(client: AsyncMock) -> None:
    apply_live = asyncio.Event()
    subscription_closed = asyncio.Event()
    contexts = []
    streams = []

    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        try:
            yield SimpleNamespace(kind="ready")
            yield _delivery("F1")
            await apply_live.wait()
            yield _delivery("F2")
        finally:
            subscription_closed.set()

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        contexts.append(context)
        feedback = context.feedback()
        streams.append(feedback)
        first = await anext(feedback)
        assert (first.task_id, first.feedback_id, first.payload) == ("task", "F1", {"revision": "F1"})
        with pytest.raises(RuntimeError, match="Only one feedback iterator"):
            await anext(context.feedback())
        await context.publish_feedback_outcome(first.feedback_id, "applied", revision=2)
        apply_live.set()
        second = await anext(feedback)
        assert (second.feedback_id, second.payload) == ("F2", {"revision": "F2"})
        await context.publish_feedback_outcome(second.feedback_id, "rejected", reason="unsupported_revision")

    client.subscribe = Mock(side_effect=subscribe)
    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    async with asyncio.timeout(2):
        assert await worker.run_once()
    client.subscribe.assert_called_once_with("updates", "task", after=None)
    assert subscription_closed.is_set()
    with pytest.raises(StopAsyncIteration):
        await anext(streams[0])
    with pytest.raises(RuntimeError, match="active task attempt"):
        contexts[0].feedback()
    with pytest.raises(RuntimeError, match="active task attempt"):
        await contexts[0].feedback_history()
    with pytest.raises(RuntimeError, match="active task attempt"):
        await contexts[0].publish_feedback_outcome("F1", "applied")
    client.history.assert_not_awaited()

    published = [call.args for call in client.publish.await_args_list]
    assert [(topic, event["task_id"], event["status"], event["correlation_id"]) for topic, event in published] == [
        ("relayna.status", "task", "feedback", "request"),
        ("relayna.status", "task", "feedback", "request"),
    ]
    assert [event["meta"]["spooltail_feedback"] for _, event in published] == [
        {"feedback_id": "F1", "disposition": "applied", "revision": 2},
        {"feedback_id": "F2", "disposition": "rejected", "reason": "unsupported_revision"},
    ]
    _, _, terminal = client.complete.await_args.args
    assert terminal["status"] == "completed"
    assert all(event["attempt_id"] == terminal["attempt_id"] for _, event in published)


@pytest.mark.asyncio
async def test_replacement_attempt_resumes_feedback_from_a_durable_checkpoint(client: AsyncMock) -> None:
    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        yield _delivery("F2")

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        assert context.redelivered
        assert [update.feedback_id async for update in context.feedback(after="F1")] == ["F2"]

    client.claim.return_value.generation = 2
    client.subscribe = Mock(side_effect=subscribe)
    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    assert await worker.run_once()
    client.subscribe.assert_called_once_with("updates", "task", after="F1")


@pytest.mark.asyncio
async def test_feedback_gap_is_visible_and_handler_can_replay_from_retention_floor(client: AsyncMock) -> None:
    async def subscribe(topic: str, task_id: str, *, after: str | None) -> AsyncGenerator[SimpleNamespace]:
        if after is not None:
            raise _CursorGap()
        yield _delivery("F2")

    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    with pytest.raises(_CursorGap) as error:
        await anext(context.feedback(after="F1"))
    assert error.value.earliest_event_id == "F2"
    assert [update.feedback_id async for update in context.feedback()] == ["F2"]


@pytest.mark.asyncio
async def test_feedback_history_reads_one_ordered_page_then_can_follow_live_feedback(client: AsyncMock) -> None:
    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        yield SimpleNamespace(kind="ready")
        yield _delivery("F3")

    client.history.return_value = [SimpleNamespace(event=_delivery(feedback_id).data) for feedback_id in ("F1", "F2")]
    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )

    updates = await context.feedback_history()

    client.history.assert_awaited_once_with("updates", "task", after=None)
    client.subscribe.assert_not_called()
    assert updates == [
        SpooltailFeedback(task_id="task", feedback_id="F1", payload={"revision": "F1"}),
        SpooltailFeedback(task_id="task", feedback_id="F2", payload={"revision": "F2"}),
    ]
    assert [update.feedback_id async for update in context.feedback(after=updates[-1].feedback_id)] == ["F3"]
    client.subscribe.assert_called_once_with("updates", "task", after="F2")
    assert client.history.await_count == 1


@pytest.mark.asyncio
async def test_feedback_history_returns_an_empty_page_after_the_checkpoint(client: AsyncMock) -> None:
    client.history.return_value = []
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=2, max_retries=0, feedback_topic="updates"
    )

    assert await context.feedback_history(after="F2") == []

    client.history.assert_awaited_once_with("updates", "task", after="F2")
    client.subscribe.assert_not_called()


@pytest.mark.asyncio
async def test_feedback_history_preserves_the_broker_cursor_gap(client: AsyncMock) -> None:
    gap = _CursorGap()
    client.history.side_effect = gap
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=2, max_retries=0, feedback_topic="updates"
    )

    with pytest.raises(_CursorGap) as error:
        await context.feedback_history(after="expired")

    assert error.value is gap
    assert error.value.earliest_event_id == "F2"
    client.history.assert_awaited_once_with("updates", "task", after="expired")
    client.subscribe.assert_not_called()


@pytest.mark.parametrize(
    "overrides",
    [
        {"task_id": "other"},
        {"event_id": None},
        {"event_id": ""},
        {"event_id": 7},
        {"event_id": "invalid\nid"},
        {"event_id": "日" * 100},
        {"payload": ["invalid"]},
    ],
)
@pytest.mark.asyncio
async def test_invalid_feedback_history_record_is_not_delivered(
    client: AsyncMock, overrides: dict[str, object]
) -> None:
    client.history.return_value = [SimpleNamespace(event=_delivery("F1").data | overrides)]
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )

    with pytest.raises(ValueError, match="invalid task feedback record"):
        await context.feedback_history()

    client.history.assert_awaited_once_with("updates", "task", after=None)


@pytest.mark.asyncio
async def test_feedback_history_cannot_deliver_after_the_task_attempt_closes(client: AsyncMock) -> None:
    started = asyncio.Event()
    return_records = asyncio.Event()
    readers: list[asyncio.Task[list[SpooltailFeedback]]] = []

    async def history(*args, **kwargs) -> list[SimpleNamespace]:
        started.set()
        await return_records.wait()
        return [SimpleNamespace(event=_delivery("F1").data)]

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        readers.append(asyncio.create_task(context.feedback_history()))
        await started.wait()

    client.history.side_effect = history
    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    async with asyncio.timeout(2):
        try:
            assert await worker.run_once()
            return_records.set()
            with pytest.raises(RuntimeError, match="active task attempt"):
                await readers[0]
        finally:
            for reader in readers:
                reader.cancel()
            await asyncio.gather(*readers, return_exceptions=True)

    client.history.assert_awaited_once_with("updates", "task", after=None)
    client.complete.assert_awaited_once()


@pytest.mark.asyncio
async def test_lease_loss_closes_a_pending_feedback_read_delegated_by_the_handler(client: AsyncMock) -> None:
    subscribed = asyncio.Event()
    subscription_closed = asyncio.Event()
    readers = []

    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        try:
            yield SimpleNamespace(kind="ready")
            subscribed.set()
            await asyncio.Future()
        finally:
            subscription_closed.set()

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        readers.append(asyncio.ensure_future(anext(context.feedback())))
        await asyncio.Future()

    async def lose_lease(*args, **kwargs) -> None:
        await subscribed.wait()
        raise _StaleLease()

    client.subscribe = Mock(side_effect=subscribe)
    client.settle.side_effect = lose_lease
    worker = SpooltailTaskConsumer(client=client, handler=handle, lease_ms=30, feedback_topic="updates")
    async with asyncio.timeout(2):
        with pytest.raises(_StaleLease):
            await worker.run_once()
        with pytest.raises(StopAsyncIteration):
            await readers[0]
    assert subscription_closed.is_set()
    client.complete.assert_not_awaited()


@pytest.mark.asyncio
async def test_feedback_reader_cancellation_releases_the_subscription(client: AsyncMock) -> None:
    reading = asyncio.Event()
    subscription_closed = asyncio.Event()

    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        try:
            yield _delivery("F1")
            reading.set()
            await asyncio.Future()
        finally:
            subscription_closed.set()

    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    async with asyncio.timeout(2), aclosing(context.feedback()) as feedback:
        assert (await anext(feedback)).feedback_id == "F1"
        reader = asyncio.ensure_future(anext(feedback))
        await reading.wait()
        reader.cancel()
        with pytest.raises(asyncio.CancelledError):
            await reader
    assert subscription_closed.is_set()


@pytest.mark.parametrize("data", [{"task_id": "other"}, {"event_id": "other"}, {"payload": ["invalid"]}])
@pytest.mark.asyncio
async def test_invalid_feedback_record_is_not_delivered(client: AsyncMock, data: dict[str, object]) -> None:
    async def subscribe(*args, **kwargs) -> AsyncGenerator[SimpleNamespace]:
        delivery = _delivery("F1")
        delivery.data.update(data)
        yield delivery

    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    with pytest.raises(ValueError, match="invalid task feedback record"):
        await anext(context.feedback())


@pytest.mark.asyncio
async def test_feedback_operations_require_configuration(client: AsyncMock) -> None:
    context = SpooltailTaskContext(client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0)
    with pytest.raises(RuntimeError, match="feedback is disabled"):
        context.feedback()
    with pytest.raises(RuntimeError, match="feedback is disabled"):
        await context.feedback_history()
    with pytest.raises(RuntimeError, match="feedback is disabled"):
        await context.seal_feedback()
    with pytest.raises(RuntimeError, match="feedback is disabled"):
        await context.publish_feedback_outcome("F1", "applied")
    client.subscribe.assert_not_called()
    client.history.assert_not_awaited()
    client.seal_feedback.assert_not_awaited()
    client.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_feedback_seal_requires_worker_lease(client: AsyncMock) -> None:
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    with pytest.raises(RuntimeError, match="active work lease"):
        await context.seal_feedback()
    client.seal_feedback.assert_not_awaited()


@pytest.mark.asyncio
async def test_pending_feedback_can_be_reconciled_under_same_lease_before_sealing(client: AsyncMock) -> None:
    pending = _FeedbackPending()
    client.seal_feedback.side_effect = [pending, "finalize-task"]
    client.history.return_value = [SimpleNamespace(event=_delivery("F1").data)]
    contexts = []

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        contexts.append(context)
        with pytest.raises(_FeedbackPending) as raised:
            await context.seal_feedback()
        assert raised.value is pending
        [update] = await context.feedback_history()
        await context.publish_feedback_outcome(update.feedback_id, "applied")
        assert await context.seal_feedback(after=update.feedback_id) == "finalize-task"
        await context.publish_status(status="completed", result={"artifact": "ready"})

    worker = SpooltailTaskConsumer(client=client, handler=handle, status_topic="status", feedback_topic="updates")
    assert await worker.run_once()

    lease = client.claim.return_value
    client.claim.assert_awaited_once()
    assert [call.args for call in client.seal_feedback.await_args_list] == [(lease, "status", "updates")] * 2
    assert [call.kwargs for call in client.seal_feedback.await_args_list] == [{"after": None}, {"after": "F1"}]
    client.complete.assert_awaited_once()
    assert client.complete.await_args.args[:2] == (lease, "status")
    assert client.complete.await_args.args[2]["result"] == {"artifact": "ready"}
    assert client.complete.await_args.kwargs == {"finalization_id": "finalize-task"}
    client.settle.assert_not_awaited()
    with pytest.raises(RuntimeError, match="active task attempt"):
        await contexts[0].seal_feedback(after="F1")
    assert client.seal_feedback.await_count == 2


@pytest.mark.asyncio
async def test_seal_lease_loss_skips_retry_and_terminal_settlement(client: AsyncMock) -> None:
    expired = _StaleLease()
    client.seal_feedback.side_effect = expired

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.seal_feedback(after="F1")

    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    with pytest.raises(_StaleLease) as raised:
        await worker.run_once()
    assert raised.value is expired
    client.complete.assert_not_awaited()
    client.settle.assert_not_awaited()


@pytest.mark.asyncio
async def test_sealed_completion_retries_identical_request(client: AsyncMock, monkeypatch: pytest.MonkeyPatch) -> None:
    unconfirmed = ConnectionError()
    monkeypatch.setattr("relayna.spooltail.worker._is_transient", lambda error: error is unconfirmed)
    client.seal_feedback.return_value = "finalize-task"
    client.complete.side_effect = [unconfirmed, None]

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.seal_feedback()

    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    assert await worker.run_once()
    first, second = client.complete.await_args_list
    assert first == second
    assert first.args[2]["status"] == "completed"
    assert first.kwargs == {"finalization_id": "finalize-task"}
    client.seal_feedback.assert_awaited_once()


@pytest.mark.parametrize("status", ["failed", "cancelled"])
@pytest.mark.asyncio
async def test_sealed_non_success_uses_existing_completion_request(client: AsyncMock, status: str) -> None:
    client.seal_feedback.return_value = "finalize-task"

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.seal_feedback()
        await context.publish_status(status=status)

    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="cancel", feedback_topic="updates")
    assert await worker.run_once()
    client.complete.assert_awaited_once()
    assert client.complete.await_args.args[2]["status"] == status
    assert client.complete.await_args.kwargs == {}


@pytest.mark.asyncio
async def test_cancellation_intent_still_interrupts_a_sealed_handler(client: AsyncMock) -> None:
    sealed = asyncio.Event()
    cleaned_up = asyncio.Event()
    client.seal_feedback.return_value = "finalize-task"

    async def latest(topic: str, task_id: str) -> SimpleNamespace | None:
        if not sealed.is_set() and client.latest.await_count == 1:
            return None
        await sealed.wait()
        return SimpleNamespace(event={"task_id": task_id, "event_id": "cancel"})

    async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
        await context.seal_feedback()
        sealed.set()
        try:
            await asyncio.Future()
        finally:
            cleaned_up.set()

    client.latest.side_effect = latest
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="cancel", feedback_topic="updates")
    async with asyncio.timeout(2):
        assert await worker.run_once()
    assert cleaned_up.is_set()
    client.complete.assert_awaited_once()
    assert client.complete.await_args.args[2]["status"] == "cancelled"
    assert client.complete.await_args.kwargs == {}


@pytest.mark.parametrize(
    ("feedback_id", "disposition", "revision", "reason", "error"),
    [
        ("", "applied", None, None, "feedback_id"),
        ("日" * 100, "applied", None, None, "feedback_id"),
        ("bad\nid", "applied", None, None, "feedback_id"),
        ("F1", "unknown", None, None, "disposition"),
        ("F1", "applied", True, None, "revision"),
        ("F1", "rejected", None, "x" * 257, "reason"),
    ],
)
@pytest.mark.asyncio
async def test_feedback_outcomes_reject_invalid_metadata(
    client: AsyncMock, feedback_id, disposition, revision, reason, error
) -> None:
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    with pytest.raises(ValueError, match=error):
        await context.publish_feedback_outcome(feedback_id, disposition, revision=revision, reason=reason)
    client.publish.assert_not_awaited()


@pytest.mark.asyncio
async def test_pending_work_follows_feedback_until_superseded_and_closes_both_tasks(client):
    started, work_closed, stream_closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
    seen = []

    async def subscribe(*args, **kwargs):
        try:
            await started.wait()
            yield _delivery("F1")
            yield _delivery("F2")
            pytest.fail("Reading beyond an accepted edit loses the cursor")
        finally:
            stream_closed.set()

    async def work():
        try:
            started.set()
            await asyncio.Future()
        finally:
            work_closed.set()

    async def decide(update):
        assert not work_closed.is_set()
        seen.append(update.feedback_id)
        return update.feedback_id == "F2"

    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    async with asyncio.timeout(2):
        assert await context.run_with_feedback(work, on_feedback=decide, after="F0") is None
    assert seen == ["F1", "F2"]
    assert work_closed.is_set() and stream_closed.is_set()
    client.subscribe.assert_called_once_with("updates", "task", after="F0")


@pytest.mark.asyncio
async def test_pending_feedback_can_be_cancelled_and_replayed_on_reclaim(client):
    active = asyncio.Event()
    stopped = []
    replayed = []

    async def subscribe(*args, **kwargs):
        try:
            yield _delivery("F1")
            await asyncio.Future()
        finally:
            stopped.append("stream")

    async def handler(task, context):
        async def work():
            try:
                if context.redelivered:
                    await active.wait()
                    return "fresh"
                await asyncio.Future()
            finally:
                stopped.append("work")

        async def decide(update):
            replayed.append(update.feedback_id)
            active.set()
            return False

        result = await context.run_with_feedback(work, on_feedback=decide)
        await context.seal_feedback(after="F1")
        await context.publish_status(status="completed", result={"text": result})

    client.subscribe = Mock(side_effect=subscribe)
    worker = SpooltailTaskConsumer(client=client, handler=handler, feedback_topic="updates")
    async with asyncio.timeout(2):
        attempt = asyncio.create_task(worker.run_once())
        await active.wait()
        attempt.cancel()
        with pytest.raises(asyncio.CancelledError):
            await attempt
        client.complete.assert_not_awaited()
        client.settle.assert_not_awaited()
        client.seal_feedback.assert_not_awaited()
        assert sorted(stopped) == ["stream", "work"]
        active.clear()
        client.claim.return_value.generation = 2
        assert await worker.run_once()
    assert replayed == ["F1", "F1"]
    assert sorted(stopped) == ["stream", "stream", "work", "work"]
    assert client.complete.await_args.args[2]["result"] == {"text": "fresh"}


@pytest.mark.parametrize("error", [None, _CursorGap, ValueError])
@pytest.mark.asyncio
async def test_feedback_failure_cancels_work_and_propagates(client, error):
    async def subscribe(*args, **kwargs):
        if error is _CursorGap:
            raise _CursorGap()
        if error is ValueError:
            yield _delivery("F1")

    client.subscribe = Mock(side_effect=subscribe)
    context = SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    pending = asyncio.Future()
    async with asyncio.timeout(2):
        with pytest.raises(error or RuntimeError):
            await context.run_with_feedback(lambda: pending, on_feedback=AsyncMock(side_effect=ValueError))
    assert pending.cancelled()


@pytest.fixture
def context(client):
    return SpooltailTaskContext(
        client, "status", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )


@pytest.mark.parametrize("blocked", ["provider", "chunk"])
@pytest.mark.asyncio
async def test_stream_interrupts_blocked_io_and_cancels_downstream(context, client, blocked):
    waiting = asyncio.Event()
    stopped = []
    chunks = []
    cancelled = AsyncMock()
    detached = Mock()
    children = []

    async def subscribe(*args, **kwargs):
        try:
            await waiting.wait()
            yield _delivery("edit")
            pytest.fail("Unexpected read after edit")
        finally:
            stopped.append("subscription")

    async def downstream():
        try:
            await asyncio.Future()
        finally:
            stopped.append("child")

    async def source():
        try:
            children.append(asyncio.create_task(downstream()))
            context.register_downstream(children[0])
            context.register_downstream(cancelled)
            context.register_downstream(detached)()
            yield "prefix"
            waiting.set()
            try:
                await asyncio.Future()
            except asyncio.CancelledError:
                yield "stale buffered chunk"
        finally:
            stopped.append("source")

    async def handle(chunk):
        chunks.append(chunk)
        if blocked == "chunk":
            waiting.set()
            await asyncio.Future()

    client.subscribe = Mock(side_effect=subscribe)
    async with asyncio.timeout(2):
        assert not await context.stream_with_feedback(
            source, on_chunk=handle, on_feedback=AsyncMock(return_value=True), after="last"
        )
    assert chunks == ["prefix"]
    client.subscribe.assert_called_once_with("updates", "task", after="last")
    assert sorted(stopped) == ["child", "source", "subscription"]
    assert children[0].cancelled()
    cancelled.assert_awaited_once_with()
    detached.assert_not_called()


@pytest.mark.asyncio
async def test_abandoned_stream_is_drained_before_attempt_settlement(client):
    started, closed, callback_done = asyncio.Event(), asyncio.Event(), asyncio.Event()
    streams = []

    async def subscribe(*args, **kwargs):
        yield _delivery("F1")
        await asyncio.Future()

    async def handle(task, context):
        async def source():
            try:
                context.register_downstream(callback_done.set)
                yield "a"
                started.set()
                await asyncio.Future()
            finally:
                closed.set()

        streams.append(
            asyncio.create_task(
                context.stream_with_feedback(source, on_chunk=AsyncMock(), on_feedback=AsyncMock(return_value=False))
            )
        )
        await started.wait()
        await context.defer()

    client.subscribe = Mock(side_effect=subscribe)
    sys.modules["relayna_spooltail"].SettlementAction.DEFER = "defer"
    worker = SpooltailTaskConsumer(client=client, handler=handle, feedback_topic="updates")
    async with asyncio.timeout(2):
        assert await worker.run_once()
    assert streams[0].cancelled() and closed.is_set() and callback_done.is_set()
    client.complete.assert_not_awaited()
    assert client.settle.await_args.args[1] == "defer"


@pytest.mark.asyncio
async def test_stream_suspends_delivery_during_decision_and_detaches_successfully(client, context):
    release = asyncio.Event()
    cancel = Mock()
    chunks = []

    async def subscribe(*args, **kwargs):
        yield _delivery("F1")
        await asyncio.Future()

    async def source():
        context.register_downstream(cancel)
        await release.wait()
        yield "first"
        yield "second"

    async def decide(update):
        release.set()
        await asyncio.sleep(0)
        await asyncio.sleep(0)
        assert chunks == []
        return False

    async def publish(chunk):
        chunks.append(chunk)

    client.subscribe = Mock(side_effect=subscribe)
    async with asyncio.timeout(2):
        assert await context.stream_with_feedback(source, on_chunk=publish, on_feedback=decide)
    assert chunks == ["first", "second"]
    cancel.assert_not_called()
    with pytest.raises(RuntimeError, match="active feedback run"):
        context.register_downstream(cancel)


@pytest.mark.asyncio
async def test_stream_failure_cleans_up_other_targets_and_preserves_provider_error(client, context, caplog):
    closed = asyncio.Event()
    cancelled = AsyncMock()

    async def subscribe(*args, **kwargs):
        yield SimpleNamespace(kind="ready")
        await asyncio.Future()

    async def source():
        try:
            with pytest.raises(RuntimeError, match="one feedback"):
                await context.run_with_feedback(AsyncMock(), on_feedback=AsyncMock())
            with pytest.raises(ValueError, match="child task"):
                context.register_downstream(asyncio.current_task())
            with pytest.raises(TypeError):
                context.register_downstream(42)
            context.register_downstream(Mock(side_effect=ValueError("private")))
            context.register_downstream(cancelled)
            yield "first"
        finally:
            closed.set()

    client.subscribe = Mock(side_effect=subscribe)
    with pytest.raises(OSError, match="publish failed"):
        await context.stream_with_feedback(
            source, on_chunk=AsyncMock(side_effect=OSError("publish failed")), on_feedback=AsyncMock()
        )
    assert closed.is_set()
    cancelled.assert_awaited_once()
    assert "private" not in caplog.text and "cancellation callback failed" in caplog.text


@pytest.mark.asyncio
async def test_event_driven_cancel_uses_only_one_preflight_check_and_closes_stream(client):
    active, closed, stopped = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def subscribe(topic, task_id):
        assert (topic, task_id) == ("cancel", "task")
        try:
            yield SimpleNamespace(kind="ready")
            yield SimpleNamespace(kind="status", data={"event_id": "other"})
            await active.wait()
            yield SimpleNamespace(kind="status", data={"event_id": "cancel"})
        finally:
            closed.set()

    async def handle(task, context):
        try:
            active.set()
            await asyncio.Future()
        finally:
            stopped.set()

    client.subscribe = Mock(side_effect=subscribe)
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="cancel", cancel_check_seconds=None)
    async with asyncio.timeout(2):
        assert await worker.run_once()
    assert closed.is_set() and stopped.is_set()
    client.latest.assert_awaited_once_with("cancel", "task")
    assert client.complete.await_args.args[2]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_lost_cancel_subscription_aborts_work_without_acknowledging(client):
    async def subscribe(topic, task_id):
        yield SimpleNamespace(kind="ready")

    async def handle(task, context):
        await asyncio.Future()

    client.subscribe = Mock(side_effect=subscribe)
    worker = SpooltailTaskConsumer(client=client, handler=handle, cancel_topic="cancel", cancel_check_seconds=None)
    with pytest.raises(RuntimeError, match="subscription ended"):
        await worker.run_once()
    client.complete.assert_not_awaited()
    client.settle.assert_not_awaited()
