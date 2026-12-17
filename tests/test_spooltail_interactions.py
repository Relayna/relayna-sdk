from __future__ import annotations

import asyncio
import json
import sys
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi import FastAPI, Request
from httpx import ASGITransport, AsyncClient, HTTPStatusError, MockTransport, Response

from relayna.consumer import RetryPolicy
from relayna.contracts import (
    InteractionCommand,
    InteractionDescriptor,
    InteractionMeta,
    InteractionQuestion,
    InteractionReceipt,
    InteractionRejected,
    TaskEnvelope,
)
from relayna.spooltail import (
    SpooltailFeedback,
    SpooltailFeedbackError,
    SpooltailFeedbackReceipt,
    SpooltailFeedbackSession,
    SpooltailFeedbackUncertain,
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    create_spooltail_status_router,
    request_spooltail_interaction,
)


def schema(**fields):
    return {"type": "object", "properties": fields, "required": list(fields), "additionalProperties": False}


def action(name, **fields):
    return {"name": name, "title": name.title(), "input_schema": schema(**fields)}


DESCRIPTOR = {
    "version": "1.0",
    "title": "Translation",
    "description": "Translate text",
    "input_schema": schema(text={"type": "string", "title": "Text", "minLength": 1, "maxLength": 100}),
    "actions": [
        action("change_language", language={"type": "string", "enum": ["fr", "th"], "default": "fr"}),
        action("select_page", page={"type": "integer", "minimum": 1, "maximum": 3}),
        action("answer", answer={"type": "string"}),
        action("approve", approved={"type": "boolean"}),
        action("pause"),
        action("resume"),
    ],
}
COMMAND = {"interaction_id": "i1", "action": "change_language", "input": {"language": "fr"}}
ANSWER = {
    "interaction_id": "i2",
    "action": "answer",
    "input": {"answer": "Riverbank"},
    "question_id": "q1",
    "expected_revision": 0,
}
PATH = "/tasks/task/interactions"


def router_options():
    return {
        "get_client": Mock(),
        "task_topic": "work",
        "status_topic": "events",
        "service": "translate",
        "feedback_topic": "updates",
        "spooltail_ws_url": "ws://broker/ws",
        "authorize_feedback": AsyncMock(return_value=False),
        "interaction": deepcopy(DESCRIPTOR),
        "authorize_interaction": AsyncMock(return_value=False),
    }


def service(options):
    app = FastAPI()
    app.include_router(create_spooltail_status_router(**options), prefix="/services/translate")
    return AsyncClient(transport=ASGITransport(app), base_url="http://service/services/translate/")


@pytest.mark.asyncio
async def test_interactions_require_opt_in_and_task_authorization(monkeypatch):
    session = Mock()
    monkeypatch.setattr("relayna.spooltail._interactions.SpooltailFeedbackSession", session)
    options = router_options()
    async with service(options) as http:
        options["interaction"]["actions"].clear()
        capabilities = (await http.get("/relayna/capabilities")).json()
        assert capabilities["interaction"] == DESCRIPTOR
        assert "relayna.interactions.v1" in capabilities["feature_flags"]
        assert (await http.post(PATH, json=COMMAND)).status_code == 403
    options["get_client"].assert_not_called()
    session.assert_not_called()
    request, task_id, command = options["authorize_interaction"].await_args.args
    assert isinstance(request, Request) and (task_id, command) == ("task", COMMAND)

    del options["interaction"], options["authorize_interaction"]
    async with service(options) as http:
        legacy = (await http.get("/relayna/capabilities")).json()
        assert legacy["feature_flags"] == ["spooltail.task_history.v1", "spooltail.broker.v1", "spooltail.feedback.v1"]
        assert "interaction" not in legacy
        assert (await http.post(PATH, json=COMMAND)).status_code == 404


@pytest.mark.parametrize(
    "changes",
    [{"authorize_interaction": None}, {"interaction": None}, {"feedback_topic": None, "authorize_feedback": None}],
)
def test_incomplete_router_configuration_fails_closed(changes):
    with pytest.raises(ValueError, match="Interaction"):
        create_spooltail_status_router(**(router_options() | changes))


@pytest.mark.parametrize(
    "changes",
    [
        {"version": "2.0"},
        {"service": "other"},
        {"input_schema": {"type": "array"}},
        {"input_schema": {"type": "object", "$ref": "https://invalid.example/schema"}},
        {"input_schema": {"type": "object", "additionalProperties": True}},
        {"input_schema": {"type": "object", "required": ["missing"]}},
        {"input_schema": schema(field={"type": "object"})},
        {"input_schema": schema(field={"type": "string", "$ref": "#/other"})},
        {"input_schema": schema(field={"type": "string", "default": None})},
        {"input_schema": schema(field={"type": "string", "enum": ["a", "a"]})},
        {"input_schema": schema(field={"type": "string", "enum": ["a"], "default": "b"})},
        {"input_schema": schema(field={"type": "boolean", "enum": [1]})},
        {"input_schema": schema(field={"type": "integer", "minLength": 1})},
        {"input_schema": schema(field={"type": "boolean", "minimum": 1})},
        {"input_schema": schema(field={"type": "integer", "minimum": 2, "maximum": 1})},
        {"input_schema": schema(field={"type": "string", "default": "a" * 65536})},
        {"actions": [action("cancel")]},
        {"actions": [action("pause", value={"type": "boolean"})]},
        {"actions": [action("approve", approved={"type": "integer"})]},
        {"actions": [action("answer")]},
        {"actions": [action("edit"), action("edit")]},
        {"actions": [action(f"edit_{i}") for i in range(65)]},
    ],
)
def test_invalid_or_unbounded_descriptors_cannot_be_advertised(changes):
    with pytest.raises(ValueError):
        InteractionDescriptor.model_validate(DESCRIPTOR | changes)


@pytest.mark.asyncio
async def test_admission_validates_schema_types_identifiers_and_size_before_broker(monkeypatch):
    options = router_options()
    send = AsyncMock()
    monkeypatch.setattr(SpooltailFeedbackSession, "send_feedback", send)
    async with service(options) as http:
        for patch in [
            {"action": "not_declared"},
            {"action": "changeLanguage"},
            {"action": "change__language"},
            {"action": "cancel"},
            {"interaction_id": "a/b"},
            {"interaction_id": "x" * 257},
            {"input": {}},
            {"input": {"language": "de"}},
            {"input": {"language": "fr", "secret": "private"}},
            {"input": {"language": ["fr"]}},
            {"input": {"language": "a" * 8192}},
            {"expected_revision": True},
            {"expected_revision": -1},
            {"expected_revision": "0"},
            {"question_id": None},
            {"question_id": " "},
            {"task_id": "other"},
            {"action": "answer", "input": {"answer": "missing question"}},
            {"action": "answer", "input": {"answer": " "}, "question_id": "q"},
            {"action": "approve", "input": {"approved": 1}, "question_id": "q"},
            {"action": "approve", "input": {"approved": True}},
            {"action": "pause", "input": {"now": True}},
            *({"action": "select_page", "input": {"page": value}} for value in [True, 0, 4, 1.0]),
        ]:
            result = await http.post(PATH, json=COMMAND | patch)
            assert result.status_code == 422 and "private" not in result.text
        assert (await http.post("/tasks/-invalid/interactions", json=COMMAND)).status_code == 422
        assert (await http.post(PATH, content=json.dumps(COMMAND))).status_code == 422
        assert (await http.post(PATH, content=b"{", headers={"Content-Type": "application/json"})).status_code == 422
        for payload in [
            {},
            {"text": ""},
            {"text": 1},
            {"text": "hello", "parent_task_id": "task"},
            {"text": "hello", "parent_revision": False},
        ]:
            assert (await http.post("/tasks", json={"task_id": "task", "payload": payload})).status_code == 422
    options["authorize_interaction"].assert_not_awaited()
    options["get_client"].assert_not_called()
    send.assert_not_awaited()


@pytest.mark.asyncio
async def test_client_preserves_wire_command_and_receipt_scope(monkeypatch):
    async def authorize(request, task_id, command):
        assert request.headers["authorization"] == "Bearer demo"
        assert task_id == "task" and command == ANSWER
        command["input"].clear()
        return True

    options = router_options() | {"authorize_interaction": authorize}
    send = AsyncMock(return_value=SpooltailFeedbackReceipt("task", "i2", 101, 2))
    monkeypatch.setattr(SpooltailFeedbackSession, "send_feedback", send)
    async with service(options) as http:
        http.headers["authorization"] = "Bearer demo"
        receipt = await request_spooltail_interaction(http, "task", ANSWER)
        assert receipt == InteractionReceipt(task_id="task", interaction_id="i2", status="received", offset=101)
        send.assert_awaited_once_with("task", ANSWER, feedback_id="i2")
        with pytest.raises(ValueError, match="task ID"):
            await request_spooltail_interaction(http, "../task", ANSWER)
        for failure, expected in [
            (ValueError("private"), 422),
            (SpooltailFeedbackError(400, "private"), 422),
            (SpooltailFeedbackError(404, "private"), 404),
            (SpooltailFeedbackError(409, "private"), 409),
            (SpooltailFeedbackUncertain(task_id="task", feedback_id="i2"), 503),
        ]:
            send.side_effect = failure
            with pytest.raises(HTTPStatusError) as exc:
                await request_spooltail_interaction(http, "task", ANSWER)
            assert exc.value.response.status_code == expected and "private" not in exc.value.response.text

    async with AsyncClient(
        transport=MockTransport(lambda _: Response(202, json=receipt.model_dump())), base_url="http://api"
    ) as http:
        with pytest.raises(ValueError, match="Unexpected"):
            await request_spooltail_interaction(http, "other", ANSWER)


def test_standard_actions_lineage_and_schema_defaults():
    descriptor = InteractionDescriptor.model_validate(DESCRIPTOR)
    assert descriptor.model_dump() == DESCRIPTOR
    assert InteractionCommand.model_validate(COMMAND).model_dump() == COMMAND
    descriptor.validate_submission(
        "child", {"text": "ok", "parent_task_id": "parent", "parent_service": "other", "parent_revision": 1}
    )
    for name, data in (("pause", {}), ("resume", {}), ("select_page", {"page": 1}), ("approve", {"approved": False})):
        descriptor.validate_command(InteractionCommand.model_validate(ANSWER | {"action": name, "input": data}))
    with pytest.raises(ValueError, match="RFC 3339"):
        InteractionQuestion.model_validate({"id": "q", "prompt": "question", "expires_at": "tomorrow"})


def question_state(**changes):
    return InteractionMeta(
        revision=0,
        allowed_actions=["answer", "cancel"],
        question=InteractionQuestion.model_validate(
            {
                "id": "q1",
                "prompt": "Which bank?",
                "choices": ["Financial institution", "Riverbank"],
                "expires_at": "2099-01-01T00:00:00Z",
                **changes,
            }
        ),
    )


@pytest.mark.parametrize(
    ("task_id", "feedback_id", "patch", "state", "reason"),
    [
        ("other", "i2", {}, question_state(), "interaction_mismatch"),
        ("task", "different", {}, question_state(), "interaction_mismatch"),
        ("task", "i2", {"input": {}}, question_state(), "invalid_command"),
        ("task", "i2", {"expected_revision": 1}, question_state(), "stale_revision"),
        ("task", "i2", {"question_id": "old"}, question_state(), "question_mismatch"),
        ("task", "i2", {}, InteractionMeta(revision=0), "question_mismatch"),
        ("task", "i2", {}, InteractionMeta(revision=0, allowed_actions=[]), "action_not_allowed"),
        ("task", "i2", {}, question_state(expires_at="2000-01-01T00:00:00+07:00"), "question_expired"),
        ("task", "i2", {"input": {"answer": "private"}}, question_state(), "invalid_choice"),
    ],
)
@pytest.mark.asyncio
async def test_apply_time_validation_and_task_scoped_rejections(task_id, feedback_id, patch, state, reason):
    client = AsyncMock()
    context = SpooltailTaskContext(
        client, "events", TaskEnvelope(task_id="task"), generation=1, max_retries=0, feedback_topic="updates"
    )
    descriptor = InteractionDescriptor.model_validate(DESCRIPTOR)
    update = SpooltailFeedback(task_id, feedback_id, ANSWER | patch)
    with pytest.raises(InteractionRejected) as exc:
        context.validate_interaction(update, descriptor=descriptor, state=state)
    assert exc.value.reason == reason
    if reason == "interaction_mismatch":
        with pytest.raises(InteractionRejected):
            await context.publish_interaction_decision(update, disposition="rejected", revision=0)
        client.publish.assert_not_awaited()
    else:
        await context.publish_interaction_decision(
            update, disposition="rejected", revision=state.revision, reason=reason
        )
        event = client.publish.await_args.args[1]
        assert event["status"] == "feedback"
        assert event["meta"] == {
            "interaction": {
                "revision": 0,
                "interaction_id": "i2",
                "action": "answer",
                "disposition": "rejected",
                "reason": reason,
            }
        }


@pytest.fixture
def broker(monkeypatch):
    actions = SimpleNamespace(RENEW="renew", DEFER=5, RETRY="retry")
    native = SimpleNamespace(SettlementAction=actions, StaleLeaseError=type("StaleLease", (Exception,), {}))
    monkeypatch.setitem(sys.modules, "relayna_spooltail", native)
    monkeypatch.setitem(sys.modules, "grpc", SimpleNamespace(StatusCode=SimpleNamespace()))
    monkeypatch.setitem(sys.modules, "grpc.aio", SimpleNamespace(AioRpcError=OSError))
    client = AsyncMock()
    client.claim.return_value = SimpleNamespace(generation=1, record=SimpleNamespace(event={"task_id": "task"}))
    client.latest.return_value = None
    return client


@pytest.mark.asyncio
async def test_defer_discards_no_retries_and_only_completes_after_sealing(broker):
    descriptor = InteractionDescriptor.model_validate(DESCRIPTOR)
    state = question_state()
    attempts = []
    lease = broker.claim.return_value
    broker.history.return_value = [SimpleNamespace(event={"task_id": "task", "event_id": "i2", "payload": ANSWER})]
    broker.seal_feedback.return_value = "seal"

    async def handle(task, context):
        attempts.append(context)
        if not context.redelivered:
            await context.publish_interaction(status="waiting_for_input", state=state)
            await context.defer()
            return
        if context.deferrals == 1:
            await context.defer(delay_ms=50)
            return
        [update] = await context.feedback_history(after="i1")
        command = context.validate_interaction(update, descriptor=descriptor, state=state)
        assert command.input == ANSWER["input"]
        await context.publish_interaction_decision(update, disposition="applied", revision=1)
        await context.seal_feedback(after=update.feedback_id)
        with pytest.raises(RuntimeError, match="sealed"):
            await context.defer()
        await context.publish_interaction(status="completed", state=InteractionMeta(revision=1))

    worker = SpooltailTaskConsumer(client=broker, handler=handle, feedback_topic="updates")
    assert await worker.run_once()
    broker.settle.assert_awaited_once_with(lease, 5, delay_ms=1000)
    broker.complete.assert_not_awaited()
    waiting = broker.publish.await_args.args[1]
    assert waiting["status"] == "waiting_for_input"
    assert waiting["meta"] == {"interaction": state.model_dump(mode="json", exclude_none=True)}
    with pytest.raises(RuntimeError, match="active work lease"):
        await attempts[0].defer()
    with pytest.raises(RuntimeError, match="active task attempt"):
        await attempts[0].feedback_history()
    lease.generation, lease.deferrals = 3, 1
    assert await worker.run_once()
    broker.settle.assert_awaited_with(lease, 5, delay_ms=50)
    broker.complete.assert_not_awaited()
    lease.generation, lease.deferrals = 5, 2
    assert await worker.run_once()
    assert [attempt.retry_attempt for attempt in attempts] == [0, 0, 0]
    broker.history.assert_awaited_once_with("updates", "task", after="i1")
    decision = broker.publish.await_args.args[1]
    assert decision["meta"]["interaction"] == {
        "revision": 1,
        "interaction_id": "i2",
        "action": "answer",
        "disposition": "applied",
    }
    broker.seal_feedback.assert_awaited_once_with(lease, "relayna.status", "updates", after="i2")
    assert broker.complete.await_args.kwargs == {"finalization_id": "seal"}
    assert broker.complete.await_args.args[2]["status"] == "completed"


@pytest.mark.asyncio
async def test_error_after_defer_uses_normal_retry_policy(broker):
    lease = broker.claim.return_value
    attempts = []

    async def fail(task, context):
        attempts.append(context.retry_attempt)
        await context.defer()
        raise RuntimeError("failed before returning")

    worker = SpooltailTaskConsumer(client=broker, handler=fail, retry_policy=RetryPolicy(max_retries=1, delay_ms=100))
    lease.generation, lease.deferrals = 5, 2
    assert await worker.run_once()
    broker.settle.assert_awaited_once_with(lease, "retry", delay_ms=100)
    broker.complete.assert_not_awaited()
    lease.generation = 7
    assert await worker.run_once()
    assert attempts == [0, 1]
    terminal = broker.complete.await_args.args[2]
    assert terminal["status"] == "failed"
    assert terminal["meta"]["spooltail_retry"] == {"attempt": 1, "max_retries": 1}


@pytest.mark.asyncio
async def test_abandoned_defer_never_settles_and_cancellation_wins_on_reclaim(broker):
    prepared = asyncio.Event()

    async def abandon(task, context):
        await context.defer()
        prepared.set()
        await asyncio.Future()

    worker = SpooltailTaskConsumer(client=broker, handler=abandon, cancel_topic="cancel")
    async with asyncio.timeout(2):
        handling = asyncio.create_task(worker.run_once())
        await prepared.wait()
        handling.cancel()
        with pytest.raises(asyncio.CancelledError):
            await handling
    broker.settle.assert_not_awaited()
    broker.complete.assert_not_awaited()
    broker.claim.return_value.generation = 2
    broker.latest.return_value = SimpleNamespace(event={"event_id": "cancel"})
    assert await worker.run_once()
    assert broker.complete.await_args.args[2]["status"] == "cancelled"


@pytest.mark.asyncio
async def test_old_client_leaves_deferred_lease_unsettled_and_normal_claims_still_work(broker):
    del sys.modules["relayna_spooltail"].SettlementAction.DEFER

    async def waiting(task, context):
        for delay in [0, -1, 3600001, True, 1.1]:
            with pytest.raises(ValueError, match="delay_ms"):
                await context.defer(delay_ms=delay)
        await context.defer()
        with pytest.raises(RuntimeError, match="deferred"):
            await context.defer()
        with pytest.raises(RuntimeError, match="deferring"):
            await context.publish_status(status="completed")
        with pytest.raises(RuntimeError, match="deferred"):
            await context.seal_feedback()

    with pytest.raises(RuntimeError, match="DEFER support"):
        await SpooltailTaskConsumer(client=broker, handler=waiting).run_once()
    broker.settle.assert_not_awaited()
    broker.complete.assert_not_awaited()
    assert await SpooltailTaskConsumer(client=broker, handler=AsyncMock()).run_once()
    assert broker.complete.await_args.args[2]["status"] == "completed"


@pytest.mark.asyncio
async def test_helper_requires_complete_decisions_and_a_seal_before_success(broker):
    async def handle(task, context):
        with pytest.raises(ValueError, match="disposition"):
            await context.publish_interaction(status="feedback", state=InteractionMeta(revision=0))
        with pytest.raises(ValueError, match="distinct"):
            await context.publish_interaction(
                status="running", state=InteractionMeta(revision=0, parent_task_id="task")
            )
        await context.publish_interaction(status="running", state=InteractionMeta(revision=0))

    assert await SpooltailTaskConsumer(client=broker, handler=handle, feedback_topic="updates").run_once()
    assert broker.publish.await_count == 1
    assert broker.complete.await_args.args[2]["status"] == "failed"
