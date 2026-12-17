"""Opt-in interaction contracts carried by ordinary task and status envelopes."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from typing import Annotated, Any, Literal, Self

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    SerializerFunctionWrapHandler,
    field_validator,
    model_serializer,
    model_validator,
)

from .task import _TASK_ID_PATTERN

_Identifier = Annotated[str, Field(pattern=_TASK_ID_PATTERN)]
_ActionName = Annotated[str, Field(pattern=r"^[a-z][a-z0-9]*(_[a-z0-9]+)*$", max_length=64)]
_Revision = Annotated[int, Field(ge=0)]
_Title = Annotated[str, Field(min_length=1, max_length=256)]
_Text = Annotated[str, Field(min_length=1, max_length=4096)]
_Scalar = str | bool | int
_TYPES = {"string": str, "integer": int, "boolean": bool}
_REPLY_FIELDS = {"answer": {"answer": "string"}, "approve": {"approved": "boolean"}, "pause": {}, "resume": {}}


class _Contract(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, hide_input_in_errors=True)

    @model_serializer(mode="wrap")
    def _wire_fields(self, serialize: SerializerFunctionWrapHandler):
        # Omitted schema keywords must stay omitted. In particular, emitting a
        # null default or null enum would change the advertised JSON Schema.
        return {
            key: value for key, value in serialize(self).items() if key in self.model_fields_set and value is not None
        }


class _Property(_Contract):
    type: Literal["string", "integer", "boolean"]
    title: _Title | None = None
    description: _Text | None = None
    enum: list[_Scalar] | None = Field(default=None, min_length=1, max_length=128)
    default: _Scalar | None = None
    minLength: int | None = Field(default=None, ge=0)
    maxLength: int | None = Field(default=None, ge=0)
    minimum: int | None = None
    maximum: int | None = None

    @model_validator(mode="after")
    def check_constraints(self) -> Self:
        if any(getattr(self, key) is None for key in self.model_fields_set):
            raise ValueError("Schema keywords cannot be null")
        if self.model_fields_set & {"minLength", "maxLength"} and self.type != "string":
            raise ValueError("Length bounds require a string")
        if self.model_fields_set & {"minimum", "maximum"} and self.type != "integer":
            raise ValueError("Numeric bounds require an integer")
        for lower, upper in ((self.minLength, self.maxLength), (self.minimum, self.maximum)):
            if lower is not None and upper is not None and lower > upper:
                raise ValueError("Invalid schema bounds")
        if self.enum is not None:
            if len(set(self.enum)) != len(self.enum):
                raise ValueError("Duplicate enum value")
            for value in self.enum:
                self.validate_value(value)
        if self.default is not None:
            self.validate_value(self.default)
        return self

    def validate_value(self, value: Any) -> None:
        if type(value) is not _TYPES[self.type] or (self.enum is not None and value not in self.enum):
            raise ValueError("Invalid property value")
        if isinstance(value, str):
            if len(value) < (self.minLength or 0) or (self.maxLength is not None and len(value) > self.maxLength):
                raise ValueError("Invalid string length")
        elif (self.minimum is not None and value < self.minimum) or (self.maximum is not None and value > self.maximum):
            raise ValueError("Invalid integer range")


class _ObjectSchema(_Contract):
    """A closed, flat object. No references, combinators or executable patterns."""

    type: Literal["object"]
    title: _Title | None = None
    description: _Text | None = None
    properties: dict[_Title, _Property] = Field(default_factory=dict, max_length=64)
    required: list[_Title] = Field(default_factory=list, max_length=64)
    additionalProperties: bool = False

    @model_validator(mode="after")
    def check_required(self) -> Self:
        if self.additionalProperties or any(getattr(self, key) is None for key in self.model_fields_set):
            raise ValueError("Only closed object schemas with non-null keywords are supported")
        if len(set(self.required)) != len(self.required) or set(self.required) - self.properties.keys():
            raise ValueError("Required properties must be distinct and defined")
        return self

    def validate_input(self, data: dict[str, Any]) -> None:
        if set(self.required) - data.keys() or data.keys() - self.properties.keys():
            raise ValueError("Missing or unexpected input fields")
        for key, value in data.items():
            self.properties[key].validate_value(value)


class InteractionAction(_Contract):
    """An action offered by a service. Cancellation has its own endpoint."""

    name: _ActionName
    title: _Title
    description: _Text | None = None
    input_schema: _ObjectSchema

    @model_validator(mode="after")
    def check_action(self) -> Self:
        if self.name == "cancel":
            raise ValueError("Use the cancellation route for cancel")
        if self.name in _REPLY_FIELDS:
            expected = _REPLY_FIELDS[self.name]
            actual = {key: prop.type for key, prop in self.input_schema.properties.items()}
            if actual != expected or set(self.input_schema.required) != expected.keys():
                raise ValueError("Invalid input schema for a standard interaction")
        return self


class InteractionCommand(_Contract):
    """Wire payload retained under the task-scoped interaction ID."""

    interaction_id: _Identifier
    action: _ActionName
    input: dict[str, _Scalar] = Field(max_length=64)
    question_id: _Identifier | None = None
    expected_revision: _Revision | None = None

    @classmethod
    def message(cls, interaction_id: str, text: str, *, expected_revision: int) -> Self:
        """Build a revision-bound message for a natural-language service."""
        command = cls(
            interaction_id=interaction_id, action="message", input={"text": text}, expected_revision=expected_revision
        )
        command.check_conversation()
        return command

    @classmethod
    def restore(cls, interaction_id: str, content_revision: int, *, expected_revision: int) -> Self:
        """Select a published snapshot using the current interaction revision as a guard."""
        command = cls(
            interaction_id=interaction_id,
            action="restore",
            input={"content_revision": content_revision},
            expected_revision=expected_revision,
        )
        command.check_conversation()
        return command

    def check_conversation(self) -> None:
        """Apply opt-in constraints without reserving these names for legacy services."""
        if self.expected_revision is None:
            raise ValueError("Conversation commands require expected_revision")
        if self.action == "message":
            text = self.input.get("text")
            if self.input.keys() != {"text"} or not isinstance(text, str) or not text.strip():
                raise ValueError("Message requires nonempty text")
        if self.action == "restore":
            revision = self.input.get("content_revision")
            if self.input.keys() != {"content_revision"} or type(revision) is not int or revision < 1:
                raise ValueError("Restore requires a positive content revision")

    @model_validator(mode="after")
    def check_command(self) -> Self:
        if any(getattr(self, key) is None for key in self.model_fields_set):
            raise ValueError("Omit optional command fields instead of sending null")
        if self.action == "cancel":
            raise ValueError("Use the cancellation route for cancel")
        if self.action in _REPLY_FIELDS:
            expected = _REPLY_FIELDS[self.action]
            if self.input.keys() != expected.keys() or any(
                type(self.input[key]) is not _TYPES[kind] for key, kind in expected.items()
            ):
                raise ValueError("Invalid standard interaction input")
        if self.action in ("answer", "approve") and self.question_id is None:
            raise ValueError("A reply requires a question ID")
        if self.action == "answer" and not str(self.input["answer"]).strip():
            raise ValueError("An answer cannot be empty")
        return self


class InteractionReceipt(_Contract):
    """The durable receipt precedes any worker decision."""

    task_id: _Identifier
    interaction_id: _Identifier
    status: Literal["received"]
    offset: int = Field(ge=0)


class _Parent(_Contract):
    parent_task_id: _Identifier | None = None
    parent_service: _Title | None = None
    parent_revision: _Revision | None = None


class InteractionDescriptor(_Contract):
    """The self-contained schema advertised by an interactive service."""

    version: Literal["1.0"]
    title: _Title
    description: _Text | None = None
    input_schema: _ObjectSchema
    actions: list[InteractionAction] = Field(max_length=64)

    @model_validator(mode="after")
    def check_descriptor(self) -> Self:
        if len({action.name for action in self.actions}) != len(self.actions):
            raise ValueError("Duplicate interaction action")
        if len(self.model_dump_json(exclude_unset=True).encode()) > 65536:
            raise ValueError("Interaction descriptor exceeds 64 KiB")
        return self

    def validate_submission(self, task_id: str, payload: dict[str, Any]) -> None:
        """Check initial input and optional child lineage without injecting defaults."""
        parent = _Parent.model_validate({key: payload[key] for key in _Parent.model_fields if key in payload})
        if parent.parent_task_id == task_id:
            raise ValueError("Child task must have a distinct ID")
        self.input_schema.validate_input(
            {
                key: value
                for key, value in payload.items()
                if key not in _Parent.model_fields or key in self.input_schema.properties
            }
        )

    def validate_command(self, command: InteractionCommand) -> None:
        """Validate declared input independently of mutable worker state."""
        for action in self.actions:
            if action.name == command.action:
                action.input_schema.validate_input(command.input)
                return
        raise ValueError("Undeclared interaction action")


class InteractionQuestion(_Contract):
    """A question in the task's current checkpoint."""

    id: _Identifier
    prompt: _Text
    choices: list[_Text] | None = Field(default=None, min_length=1, max_length=128)
    expires_at: AwareDatetime | None = None

    @field_validator("expires_at", mode="before")
    @classmethod
    def check_expiration(cls, value: Any) -> Any:
        if isinstance(value, str):
            if not re.fullmatch(r"\d{4}-\d\d-\d\d[Tt]\d\d:\d\d:\d\d(?:\.\d+)?(?:[Zz]|[+-]\d\d:\d\d)", value):
                raise ValueError("Question expiration must be an RFC 3339 timestamp")
            return datetime.fromisoformat(value.upper())
        return value


class InteractionRejected(ValueError):
    """A caller-safe reason to reject a retained command without advancing revision."""

    def __init__(self, reason: str) -> None:
        self.reason = reason
        super().__init__(reason)


class InteractionMeta(_Parent):
    """The public portion of a task's state, serialized under meta.interaction."""

    revision: _Revision
    allowed_actions: list[_ActionName] | None = Field(default=None, max_length=65)
    question: InteractionQuestion | None = None
    interaction_id: _Identifier | None = None
    action: _ActionName | None = None
    disposition: Literal["applied", "rejected"] | None = None
    reason: _Title | None = None

    def check_reply(self, command: InteractionCommand) -> None:
        """Recheck revision, current permissions and the open question at apply time."""
        if command.expected_revision is not None and command.expected_revision != self.revision:
            raise InteractionRejected("stale_revision")
        if self.allowed_actions is not None and command.action not in self.allowed_actions:
            raise InteractionRejected("action_not_allowed")
        if command.question_id is not None:
            question = self.question
            if question is None or command.question_id != question.id:
                raise InteractionRejected("question_mismatch")
            if question.expires_at is not None and question.expires_at <= datetime.now(UTC):
                raise InteractionRejected("question_expired")
            if command.action == "answer" and question.choices and command.input["answer"] not in question.choices:
                raise InteractionRejected("invalid_choice")
