import pytest
from pydantic import ValidationError

from relayna.contracts import (
    ContractAliasConfig,
    ConversationMeta,
    ConversationSnapshot,
    RevisionUsage,
    StatusEventEnvelope,
    TaskEnvelope,
    TerminalStatusSet,
    WorkflowEnvelope,
    denormalize_document_aliases,
    ensure_status_event_id,
    normalize_contract_aliases,
    normalize_event_aliases,
    public_output_aliases,
)


def test_normalize_aliases_maps_document_id_to_task_id() -> None:
    data = normalize_event_aliases({"documentId": "doc-123", "status": "ready"})
    assert data["task_id"] == "doc-123"
    assert data["documentId"] == "doc-123"


def test_denormalize_keeps_document_id() -> None:
    data = denormalize_document_aliases({"task_id": "doc-123", "status": "ready"})
    assert data["documentId"] == "doc-123"


def test_normalize_contract_aliases_maps_custom_alias_to_task_id() -> None:
    config = ContractAliasConfig(field_aliases={"task_id": "attempt_id"})

    data = normalize_contract_aliases({"attempt_id": "attempt-123", "status": "ready"}, config)

    assert data["task_id"] == "attempt-123"


def test_public_output_aliases_omits_canonical_field_when_alias_configured() -> None:
    config = ContractAliasConfig(field_aliases={"task_id": "attempt_id"})

    data = public_output_aliases({"task_id": "attempt-123", "status": "ready"}, config)

    assert data == {"attempt_id": "attempt-123", "status": "ready"}


def test_terminal_status_set() -> None:
    terminal = TerminalStatusSet({"completed", "failed"})
    assert terminal.is_terminal("completed") is True
    assert terminal.is_terminal("queued") is False


def test_ensure_status_event_id_is_deterministic_when_missing() -> None:
    event = {"task_id": "task-123", "status": "processing", "message": "Started."}

    first = ensure_status_event_id(event)
    second = ensure_status_event_id(event)

    assert first["event_id"] == second["event_id"]
    assert isinstance(first["event_id"], str)
    assert len(first["event_id"]) == 64


def test_status_event_transport_dict_adds_correlation_id_and_event_id() -> None:
    event = StatusEventEnvelope(task_id="task-123", status="processing", message="Started.")

    transport = event.as_transport_dict()

    assert transport["correlation_id"] == "task-123"
    assert isinstance(transport["event_id"], str)
    assert len(transport["event_id"]) == 64


def test_workflow_envelope_defaults_message_id_and_correlation_id() -> None:
    event = WorkflowEnvelope(task_id="task-123", stage="planner")

    transport = event.as_transport_dict()

    assert transport["task_id"] == "task-123"
    assert transport["stage"] == "planner"
    assert transport["correlation_id"] == "task-123"
    assert isinstance(transport["message_id"], str)
    assert transport["message_id"]


def test_task_envelope_accepts_priority_in_amqp_range() -> None:
    event = TaskEnvelope(task_id="task-123", priority=255)

    transport = event.model_dump(mode="json", exclude_none=True)

    assert transport["priority"] == 255


@pytest.mark.parametrize("priority", [-1, 256, "high"])
def test_task_envelope_rejects_invalid_priority(priority: object) -> None:
    with pytest.raises(ValidationError):
        TaskEnvelope(task_id="task-123", priority=priority)


def test_workflow_envelope_accepts_priority_in_amqp_range() -> None:
    event = WorkflowEnvelope(task_id="task-123", stage="planner", priority=0)

    transport = event.as_transport_dict()

    assert transport["priority"] == 0


@pytest.mark.parametrize("priority", [-1, 256, "high"])
def test_workflow_envelope_rejects_invalid_priority(priority: object) -> None:
    with pytest.raises(ValidationError):
        WorkflowEnvelope(task_id="task-123", stage="planner", priority=priority)


@pytest.mark.parametrize(
    "fields",
    [
        {},
        {"reply_to": None},
        {"reply_to": "bad/id"},
        {"sequence": -1},
        {"partial": 1},
        {"sequence": False},
        {"content_revision": 0},
        {"content_revision": True},
        {"description": "x" * 257},
        {"partial": True},
        {"partial": True, "sequence": 1, "content_revision": 2},
        {"content_revision": 1, "parent_content_revision": 1},
        {"text": "private"},
    ],
)
def test_invalid_conversation_metadata(fields):
    with pytest.raises(ValidationError) as exc:
        ConversationMeta.model_validate(fields)
    assert "private" not in str(exc.value)


@pytest.mark.parametrize(
    ("status", "content", "result"),
    [
        ("completed", {"partial": True, "sequence": 1}, {"text": "unfinished"}),
        ("running", {"content_revision": 1}, None),
        ("running", {"partial": True, "sequence": 1}, {"text": 42}),
        ("waiting_for_approval", {"content_revision": 1}, {"text": "private"}),
    ],
)
def test_invalid_conversation_output(status, content, result):
    event = StatusEventEnvelope(task_id="t", status=status, meta={"conversation": content}, result=result)
    with pytest.raises(ValueError):
        ConversationSnapshot.from_event(event)


def test_conversation_snapshot_restore_branches_without_rewriting_history():
    original = ConversationSnapshot(task_id="t", content_revision=1, text="First")
    latest = ConversationSnapshot(task_id="t", content_revision=2, parent_content_revision=1, text="Second")
    restored = original.restore(latest=latest, description="Restore first")
    assert restored.text == "First" and latest.text == "Second"
    assert restored.metadata.model_dump() == {
        "content_revision": 3,
        "parent_content_revision": 1,
        "description": "Restore first",
    }
    assert ConversationSnapshot.model_validate_json(restored.model_dump_json()) == restored
    with pytest.raises(ValidationError):
        latest.text = "changed"
    with pytest.raises(ValueError):
        latest.restore(latest=original)
    with pytest.raises(ValueError):
        original.restore(latest=ConversationSnapshot(task_id="other", content_revision=2, text="Other"))
    with pytest.raises(ValueError):
        ConversationSnapshot(task_id="t", content_revision=1, parent_content_revision=2, text="Bad")
    legacy = StatusEventEnvelope(task_id="t", status="completed", result={"text": "Legacy"})
    assert ConversationSnapshot.from_event(legacy) is None
    legacy.meta["conversation"] = "custom legacy field"
    assert StatusEventEnvelope.model_validate(legacy.as_transport_dict()).meta == legacy.meta


@pytest.mark.parametrize(
    "invalid",
    [
        {},
        {"latency_ms": -1},
        {"latency_ms": True},
        {"latency_ms": "1"},
        {"latency_ms": 1, "input_tokens": None},
        {"latency_ms": 1, "output_tokens": 2.0},
        {"latency_ms": 1, "reused_segments": -1},
        {"latency_ms": 1, "model": 4},
        {"latency_ms": 1, "provider_response": "private"},
        *[{"latency_ms": 1, "estimated_cost_usd": cost} for cost in (True, -1, "0", float("inf"), float("nan"))],
    ],
)
def test_revision_usage_requires_known_strict_measurements(invalid):
    with pytest.raises(ValidationError) as error:
        RevisionUsage.model_validate(invalid)
    assert "private" not in str(error.value)


@pytest.mark.parametrize("status", ["running", "revising", "completed"])
def test_revision_usage_roundtrip_and_restore(status):
    fields = {"latency_ms": 6, "input_tokens": 0, "model": "example", "estimated_cost_usd": 0.01}
    metadata = {"conversation": {"content_revision": 1}, "revision_usage": fields}
    event = StatusEventEnvelope(task_id="t", status=status, meta=metadata, result={"text": "First"})
    decoded = StatusEventEnvelope.model_validate_json(event.model_dump_json())
    snapshot = ConversationSnapshot.from_event(decoded)
    assert snapshot.usage == decoded.revision_usage == RevisionUsage(**fields)
    assert snapshot.metadata.model_dump() == metadata["conversation"]
    assert snapshot.model_dump()["usage"] == fields
    assert ConversationSnapshot.model_validate_json(snapshot.model_dump_json()) == snapshot
    with pytest.raises(ValidationError):
        snapshot.usage.latency_ms = 2
    assert snapshot.restore(latest=snapshot).usage is None
    restored = snapshot.restore(latest=snapshot, usage=RevisionUsage(latency_ms=1, reused_segments=1))
    assert restored.usage.model_dump() == {"latency_ms": 1, "reused_segments": 1}
    assert restored.parent_content_revision == 1
    assert decoded.as_transport_dict()["meta"] == metadata


@pytest.mark.parametrize(
    ("status", "conversation"),
    [
        ("running", None),
        ("running", {"partial": True, "sequence": 0}),
        ("feedback", {"reply_to": "m1"}),
        *[
            (status, {"content_revision": 1})
            for status in (
                "paused",
                "waiting_for_input",
                "waiting_for_approval",
                "finalizing",
                "failed",
                "cancelled",
                "custom",
            )
        ],
    ],
)
def test_usage_requires_a_public_snapshot_without_changing_legacy_transport(status, conversation):
    meta = {"revision_usage": {"latency_ms": 0}}
    if conversation is not None:
        meta["conversation"] = conversation
    event = StatusEventEnvelope(task_id="t", status=status, meta=meta, result={"text": "First"})
    assert StatusEventEnvelope.model_validate(event.as_transport_dict()).meta == meta
    with pytest.raises(ValueError):
        _ = event.revision_usage
    with pytest.raises(ValueError):
        ConversationSnapshot.from_event(event)
