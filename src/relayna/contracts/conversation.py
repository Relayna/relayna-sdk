"""Opt-in conversation v1 capabilities and public content on ordinary status events."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

from .interactions import InteractionCommand, InteractionDescriptor, _Contract, _Identifier

if TYPE_CHECKING:
    from .status import StatusEventEnvelope


class ConversationDescriptor(_Contract):
    """The complete conversation capability of an interactive service."""

    version: Literal["1.0"]
    natural_language: bool
    strategy: Literal["live", "reexecute", "incremental", "postprocess", "clarify", "read_only"]
    streaming: bool
    revisions: bool
    side_effects: Literal["read_only", "external"]
    output: Literal["text", "sources"]

    def validate_actions(self, descriptor: InteractionDescriptor) -> None:
        """Reject contradictory or ambiguous message and restore declarations."""
        actions = {action.name: action.input_schema for action in descriptor.actions}
        if self.natural_language != ("message" in actions):
            raise ValueError("Natural language support must match the message action")
        if not self.revisions and "restore" in actions:
            raise ValueError("Restore requires revision support")
        for name, key, kind in (("message", "text", "string"), ("restore", "content_revision", "integer")):
            if name in actions:
                schema = actions[name]
                if schema.required != [key] or set(schema.properties) != {key} or schema.properties[key].type != kind:
                    raise ValueError(f"Invalid {name} action schema")

    def validate_command(self, descriptor: InteractionDescriptor, command: InteractionCommand) -> None:
        """Apply conversation constraints at admission and again on journal replay."""
        self.validate_actions(descriptor)
        descriptor.validate_command(command)
        command.check_conversation()


class ConversationMeta(_Contract):
    """Public metadata under meta.conversation. Content belongs in result.text."""

    reply_to: _Identifier | None = None
    content_revision: int | None = Field(default=None, ge=1)
    parent_content_revision: int | None = Field(default=None, ge=1)
    partial: bool | None = None
    sequence: int | None = Field(default=None, ge=0)
    description: str | None = Field(default=None, max_length=256)

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        if not self.model_fields_set or any(getattr(self, key) is None for key in self.model_fields_set):
            raise ValueError("Provide at least one conversation field and omit null fields")
        if self.partial and (self.sequence is None or self.content_revision is not None):
            raise ValueError("Partial output requires a sequence and cannot be a snapshot")
        if self.parent_content_revision is not None and (
            self.content_revision is None or self.parent_content_revision >= self.content_revision
        ):
            raise ValueError("A parent must identify an earlier snapshot")
        return self

    def validate_event(self, status: str, result: dict[str, Any] | None) -> None:
        """Check invariants that involve fields outside the metadata."""
        if self.partial or self.content_revision is not None:
            if not isinstance((result or {}).get("text"), str):
                raise ValueError("Conversation output requires result.text")
            if status in ("waiting_for_approval", "cancelled", "failed"):
                raise ValueError("Cannot publish conversation output in this state")
        if self.partial and status == "completed":
            raise ValueError("Cannot complete a partial result")


class RevisionUsage(_Contract):
    """Service-reported rendering measurements for one complete public version."""

    model_config = ConfigDict(frozen=True, allow_inf_nan=False, revalidate_instances="always")

    latency_ms: int = Field(ge=0)
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    estimated_cost_usd: float | None = Field(default=None, ge=0)
    model: str | None = None
    reused_segments: int | None = Field(default=None, ge=0)

    @model_validator(mode="after")
    def check_fields(self) -> Self:
        if any(getattr(self, key) is None for key in self.model_fields_set):
            raise ValueError("Omit unknown revision measurements")
        return self

    def validate_event(self, status: str, conversation: ConversationMeta | None) -> None:
        if (
            status not in ("running", "revising", "completed")
            or not conversation
            or conversation.content_revision is None
        ):
            raise ValueError("Revision usage requires a complete public snapshot")


class ConversationSnapshot(BaseModel):
    """One complete, immutable text result from a task's published history."""

    model_config = ConfigDict(extra="forbid", strict=True, frozen=True, hide_input_in_errors=True)

    task_id: _Identifier
    content_revision: int = Field(ge=1)
    text: str
    parent_content_revision: int | None = Field(default=None, ge=1)
    description: str | None = Field(default=None, max_length=256)
    usage: RevisionUsage | None = None

    @model_validator(mode="after")
    def check_parent(self) -> Self:
        if self.parent_content_revision is not None and self.parent_content_revision >= self.content_revision:
            raise ValueError("A parent must identify an earlier snapshot")
        return self

    @property
    def metadata(self) -> ConversationMeta:
        return ConversationMeta.model_validate(self.model_dump(exclude={"task_id", "text", "usage"}, exclude_none=True))

    @classmethod
    def from_event(cls, event: StatusEventEnvelope) -> Self | None:
        """Read a published snapshot, skipping partials, replies and legacy events."""
        usage = event.revision_usage
        meta = event.conversation
        if meta is None or meta.content_revision is None:
            return None
        assert event.result is not None
        return cls(
            task_id=event.task_id,
            content_revision=meta.content_revision,
            text=event.result["text"],
            parent_content_revision=meta.parent_content_revision,
            description=meta.description,
            usage=usage,
        )

    def restore(
        self, *, latest: ConversationSnapshot, description: str | None = None, usage: RevisionUsage | None = None
    ) -> Self:
        """Branch from this snapshot using the task's highest committed number."""
        if self.task_id != latest.task_id or self.content_revision > latest.content_revision:
            raise ValueError("Restore requires the latest snapshot of the same task")
        return type(self)(
            task_id=self.task_id,
            content_revision=latest.content_revision + 1,
            parent_content_revision=self.content_revision,
            text=self.text,
            description=description,
            usage=usage,
        )
