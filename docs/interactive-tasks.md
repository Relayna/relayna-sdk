# Interactive tasks on Spooltail

An interactive worker can ask a question, release its lease and resume when
a user replies. The HTTP caller gets a durable receipt first. The worker
publishes its decision later on the task's existing status feed.

This opt-in API requires the development SDK with the `spooltail` extra and
a [private Spooltail broker](spooltail.md#install-and-start-spooltail).
For `context.defer()`, use a broker and native Python client that support
`SettlementAction.DEFER` and `Lease.deferrals`. The installer pinned to 0.0.8
does not provide deferral. Ordinary workers still work with that client.

## Advertise a service

Use the same descriptor for HTTP admission and worker validation. Configure
separate topics per service. Install the router under the normal service
prefix and protect the whole service, including submission, status, history,
events and cancellation, with your existing access policy.

```python
from fastapi import Request

from relayna.contracts import InteractionDescriptor
from relayna.spooltail import create_spooltail_status_router

descriptor = InteractionDescriptor.model_validate({
    "version": "1.0",
    "title": "Translation",
    "description": "Translate text",
    "input_schema": {
        "type": "object",
        "properties": {"text": {"type": "string", "minLength": 1}},
        "required": ["text"],
    },
    "actions": [{
        "name": "answer",
        "title": "Answer",
        "input_schema": {
            "type": "object",
            "properties": {"answer": {"type": "string"}},
            "required": ["answer"],
        },
    }],
})


async def deny_ws(websocket, task_id):
    return False


async def authorize(request: Request, task_id: str, command: dict) -> bool:
    # The application authenticates the caller and checks tenant, task and action.
    return await access.can_interact(request, "translation", task_id, command["action"])


topics = dict(task_topic="translation.tasks", status_topic="translation.status",
              feedback_topic="translation.feedback", cancel_topic="translation.cancel")
app.include_router(create_spooltail_status_router(
    get_client=lambda: app.state.spooltail,
    service="translation",
    spooltail_ws_url="ws://broker:7474/ws",
    authorize_feedback=deny_ws,
    interaction=descriptor,
    authorize_interaction=authorize,
    **topics,
))
```

The application supplies `app`, its native client and `access`. The SDK passes
the validated wire dictionary to `authorize_interaction` before opening the
broker connection. Returning false denies the command with 403. The separate
WebSocket policy above denies raw feedback so it cannot bypass HTTP policy.

`GET /relayna/capabilities` adds `relayna.interactions.v1` to `feature_flags`
and returns the descriptor under `interaction`. Use the registered service ID
for routing. Omitting both interaction options leaves the existing routes and
capability response unchanged.

The descriptor is limited to 64 KiB and 64 distinct lowercase snake_case
actions. Use closed, flat object schemas with up to 64 named properties and
an optional `required` list. Supported types are `string`, `boolean` and
`integer`. Properties can have `title`, `description`, `enum` (up to 128 values),
`default`, string length limits (`minLength`, `maxLength`) or integer bounds
(`minimum`, `maximum`). Defaults guide forms and never change submitted data.
Unknown fields, references and unsupported schema keywords are rejected.
`POST /tasks` validates the task's `payload` against `input_schema`. Give
each child a distinct task ID. Optional `parent_task_id`, `parent_service`
and `parent_revision` travel in its payload and can be included in its
`InteractionMeta` as lineage.

## Send a reply

Use an authenticated HTTPX client whose base URL includes the registered
service prefix, for example `/services/translation`. The helper calls
`POST /tasks/{task_id}/interactions` with JSON. A Gateway client can use
`POST /v1/tasks/{service}~{id}/interactions` with the same body.

```python
from relayna.spooltail import request_spooltail_interaction

receipt = await request_spooltail_interaction(http, "task-42", {
    "interaction_id": "reply-1",
    "action": "answer",
    "input": {"answer": "Riverbank"},
    "question_id": "q1",
    "expected_revision": 0,
})
```

A 202 response carries `task_id`, `interaction_id`, `status: "received"` and
the journal `offset`. Retry an uncertain request with the identical ID and
body to recover its receipt, including after sealing. Changed content under
that ID or a new command after sealing returns 409. Invalid commands return
422. Task, interaction and question IDs use the same 1–256 character task ID
syntax. Both the request and the broker command including its topics must
fit in 8 KiB. Supply a nonnegative `expected_revision` to guard against stale
updates. Both `answer` and `approve` require the open question's ID. Use
`{"approved": true}` or `{"approved": false}` for approval and `{}` for pause
and resume. Advertise only actions you implement. Use the existing
[`/cancel` route](spooltail.md#cancel-a-task) for cancellation.

## Resolve commands in a worker

Use a local async handler with the same `topics`. Persist each question with
a fresh ID and an aware expiry. Restore that exact state on redelivery.
For example, publish this state once when opening a question.

```python
from datetime import UTC, datetime, timedelta

from relayna.contracts import InteractionMeta, InteractionQuestion, InteractionRejected

state = InteractionMeta(
    revision=0,
    allowed_actions=["answer", "cancel"],
    question=InteractionQuestion(
        id="q1",
        prompt="Which bank?",
        choices=["Financial institution", "Riverbank"],
        expires_at=datetime.now(UTC) + timedelta(minutes=10),
    ),
)
await context.publish_interaction(status="waiting_for_input", state=state)
```

Read `await context.feedback_history(after=last_resolved_id)` until a page
is empty. Each page contains up to 64 records. Revalidate each record against
the **current** state immediately before applying it. The application owns
the durable checkpoint. The following example assumes its `store` saves
each decision and effect atomically by service, task and feedback ID.

```python
async def resolve(task, context, update, state, store):
    key = (task.service, task.task_id, update.feedback_id)
    decision = await store.get_decision(key)
    if decision is None:
        try:
            command = context.validate_interaction(update, descriptor=descriptor, state=state)
        except InteractionRejected as exc:
            decision = await store.reject_once(key, state.revision, exc.reason)
        else:
            decision = await store.apply_once(key, state.revision, command)

    await context.publish_interaction_decision(
        update, disposition=decision.disposition, revision=decision.revision, reason=decision.reason
    )
    await store.mark_reported(key)
```

Reject replies to missing, superseded or expired questions without advancing
the revision. Close the question on acceptance. Use caller-safe reason codes
and keep command inputs out of status metadata. Replayed `feedback` events
can repeat after a crash. Deduplicate them by task and interaction ID.
Read the decision under `meta.interaction` via status, history or SSE.

While waiting, save the checkpoint, call `await context.defer(delay_ms=1000)`
and return immediately. Only a successful handler return releases the lease
for another claim after 1–3,600,000 ms. Deferrals leave the retry budget
intact. On reclaim, check for expiration even when no reply has arrived.

Before completing, call `await context.seal_feedback(after=last_resolved_id)`
with the last resolved ID or `None`. On `FeedbackPendingError`, drain newer
commands and retry the seal. Use the returned finalization ID to deduplicate
external writes. A handler using interaction helpers that returns successfully
without deferring or sealing triggers the normal handler failure policy.
See [worker checkpoints](spooltail.md#apply-feedback-at-a-worker-checkpoint)
for cursor gaps and replay.

## Conversation services

A service can answer questions during a task, stream a draft or let the
caller restore earlier content. A search service can also advertise that a
caller should submit new structured input to rerun it. Neither the service
nor the SDK needs a language model for this.

For a runnable example, use a private local broker with feedback and
sealing enabled and the matching native Python client installed. Run
`uv run --no-sync python examples/spooltail_conversation.py`. The example
uses an in-process HTTP client and separate disposable topics. It sends
“How many words?” during formatting. Expect a partial title, a reply of
`3 words` and a completed title of `A Winter Walk`. The interaction revision
stays at zero throughout.

### Advertise support

Pass `conversation=capability` alongside `interaction=descriptor` when
creating the router. Both arguments accept models or dictionaries. The
following configuration extends the translation descriptor above.

```python
from relayna.contracts import ConversationDescriptor, InteractionDescriptor

capability = ConversationDescriptor(
    version="1.0",
    natural_language=True,
    strategy="incremental",
    streaming=True,
    revisions=True,
    side_effects="read_only",
    output="text",
)


def action(name, field, schema):
    return {
        "name": name,
        "title": name.title(),
        "input_schema": {
            "type": "object",
            "properties": {field: schema},
            "required": [field],
        },
    }


descriptor = InteractionDescriptor.model_validate({
    **descriptor.model_dump(),
    "actions": [
        *descriptor.actions,
        action("message", "text", {"type": "string", "minLength": 1}),
        action("restore", "content_revision", {"type": "integer", "minimum": 1}),
    ],
})
```

The capability response adds `relayna.conversation.v1` to `feature_flags`
and includes all seven fields under `conversation`. Check the flag and the
descriptor before using these features. Omitting `conversation` preserves
existing interaction commands, including any custom actions with the same
names. The router rejects unknown fields, invalid types and conflicting
action schemas at startup.

| Field | Meaning |
| --- | --- |
| `version` | Use `"1.0"`. |
| `natural_language` | Set to true exactly when the service accepts the `message` action. |
| `strategy` | Use `live` for in-flight changes, `incremental` for selective work, `reexecute` for a fresh run, `postprocess` to transform a result, `clarify` to ask for more input or `read_only` for questions. |
| `streaming` | Whether the service publishes cumulative partial results. |
| `revisions` | Whether the service publishes numbered snapshots. Declare `restore` separately to allow branching. |
| `side_effects` | Use `read_only` or `external`. Require explicit authorization before any external effect. |
| `output` | Use `text` or `sources`. For sources, put a JSON-encoded array of objects with string `title`, `url` and `snippet` in `result.text`. The same array can also appear in `result.sources`. |

A structured service may set `natural_language=False` and declare
`actions=[]`. Use its task schema for a new execution. Always check the
current task's `allowed_actions` before presenting controls.

### Answer while work is pending

Use the existing authorized interaction route. Supply the current
`meta.interaction.revision` even for a question, since the service may
interpret a message as an edit. A receipt only confirms journal admission.

```python
from relayna.contracts import InteractionCommand

question = InteractionCommand.message("m1", "How many paragraphs?", expected_revision=4)
await request_spooltail_interaction(http, "task-42", question)
```

`context.run_with_feedback(render, after=cursor, on_feedback=resolve)`
runs a zero-argument async callable and reads retained and live updates in
order. The callback receives one `SpooltailFeedback` at a time. Revalidate
each update with `context.validate_interaction(update, descriptor=descriptor,
state=state, conversation=capability)`. Apply the same persistence and
rejection rules as for other interactions.

- For a read-only question, preserve both revisions. Use
  `await context.reply(update, state=state, message="Three paragraphs.")`
  to report the applied decision and reply together. Return `False` from
  the callback to keep working.
- For an accepted edit, advance the interaction revision and clear the old
  partial. Return `True` to cancel and await the pending work. The helper
  returns `None`. Restart from the saved checkpoint. Keep irreversible
  effects outside the cancellable callable.
- On ordinary completion the helper returns the callable's result. Drain
  any final arrivals and seal as described above. A failed callback or
  subscription cancels the work and propagates the error. Use a single
  feedback iterator per attempt.

The reply text travels in `event.message`. The associated command ID is in
`meta.conversation.reply_to`. Use `publish_interaction(..., message=...,
conversation={"reply_to": ...})` to reannounce a persisted reply. Keep
user inputs, prompts and provider output out of metadata.

### Publish and restore snapshots

```python
from relayna.contracts import ConversationSnapshot

await context.publish_partial(state=state, sequence=0, text="First")
await context.publish_partial(state=state, sequence=1, text="First paragraph")
first = ConversationSnapshot(task_id=task.task_id, content_revision=1, text="First paragraph.")
# Commit the complete snapshot and its service settings before announcing it.
await context.publish_snapshot(state=state, snapshot=first)
```

Each partial replaces the displayed text. Persist the increasing sequence
per interaction revision across attempts. Discard previous partials on a
new interaction revision or complete result. Give complete snapshots
consecutive positive numbers scoped to the task. Reuse the same number on
replay and on final completion. Keep feedback cursors, status event IDs,
interaction revisions and content revisions separate.

A caller at interaction revision 7 can request a branch from content 1.

```python
restore = InteractionCommand.restore("r1", 1, expected_revision=7)
await request_spooltail_interaction(http, "task-42", restore)
```

After validation, load the requested published snapshot and the highest
numbered snapshot for the same service and task from durable storage.
Use `branch = selected.restore(latest=latest, description="Restored draft")`.
If the latest number is 3, this creates content 4 with parent 1. Persist
the branch, restored settings, new interaction revision and decision
atomically under the interaction ID. On redelivery reannounce the recorded
branch. Reject an unavailable revision without allocating a new number.

For approval-gated tasks, keep all drafts private. Withhold partials,
snapshots, restore and finish until approval. The service owns this policy
and must enforce it at every checkpoint, including in replies. Publish
only the approved output after sealing. Never finish or restore a partial.

Readers can use `event.conversation` on a `StatusEventEnvelope` for typed
metadata or `ConversationSnapshot.from_event(event)` to select complete
snapshots from history or SSE. Deduplicate by task and content number.
The service's durable store remains authoritative if history is truncated.

### Wake a deferred task

On a compatible broker, enable `SPOOLTAIL_WAKE_DEFERRED=1` and use matching
topics such as `translate.tasks`, `translate.feedback` and `translate.cancel`.
A matching control can make a deferred task eligible for an earlier claim.
Continue to set a finite delay for question expiry and for brokers without
wake support. The SDK uses the same deferral and feedback calls in both cases.
