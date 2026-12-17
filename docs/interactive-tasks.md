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
