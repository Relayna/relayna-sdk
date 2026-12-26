# Portable services

Use `RelaynaService` to run one Python handler on RabbitMQ with Redis or
Spooltail. The service owns its worker and FastAPI routes. A producer can
also submit tasks without running a worker. Portable services require
SDK 1.18.0 or later. To wrap an existing HTTP endpoint or MCP tool,
use [Relayna Bridge](bridge-quickstart.md) in SDK 1.19.1.

| Mode | Initial input | Later input | Typical result |
| --- | --- | --- | --- |
| `standard` | A validated form | None | A report |
| `interactive` | A validated form | Declared actions such as `approve` | Approved text or failure |
| `conversational` | A validated form | Actions and optional revision-bound messages | Snapshots, text or sources |

## Configure one backend

From this checkout, run `uv sync --extra dev` for a local development
environment. For an application, build with `uv build --wheel` and install
that wheel in its own environment. Use Python 3.13 or newer.

The constructor reads `RELAYNA_BACKEND` (default `rabbitmq_redis`) and
`RELAYNA_MODE` (default `standard`) unless you pass `backend=` or `mode=`.
It validates the selected configuration before opening connections.
A Spooltail worker or producer can construct the service and submit tasks
without loading RabbitMQ or Redis. Call `service.router()` in the process
that serves HTTP to load the shared API routes.

* **RabbitMQ and Redis** use the base package. Set `RELAYNA_AMQP_URL_FILE`
  and `RELAYNA_REDIS_URL_FILE` to mounted secret files, each containing one
  URL. Alternatively set `RELAYNA_AMQP_URL` and `RELAYNA_REDIS_URL` directly.
  Choose a single source for each. Use `amqp` or `amqps` and `redis` or
  `rediss` with a hostname. Keep credentials out of descriptors and logs.
  Use a private RabbitMQ instance and standalone Redis with AOF persistence
  and `noeviction`. This transport needs no native Spooltail client, gRPC
  or WebSocket dependency.
* **Spooltail** uses the `spooltail` extra and a matching native client.
  Follow the [installation guide](spooltail.md#install-and-start-spooltail).
  Set `RELAYNA_BACKEND=spooltail` and `SPOOLTAIL_TARGET` to the gRPC
  `host:port` (default `spooltail:7443`). For either mode with actions,
  set `SPOOLTAIL_WS_URL` to the private broker WebSocket endpoint
  (default `ws://spooltail:7474/ws`). These preview defaults assume an
  isolated, trusted network. Use `spooltail_tls=True` and a `wss` URL for
  TLS-enabled listeners. The pinned 0.0.8 pair supports ordinary work,
  cancellation and feedback. Deferral requires a broker and client with
  `DEFER` and `Lease.deferrals`. Use the Spooltail 0.1.0 broker and run
  `relayna-install-spooltail --version 0.1.0` in the service environment.
  Back up existing broker volumes offline before upgrading. Restore the
  matching backup before going back to an older broker.

## Submit and process a standard task

Save this example as `report.py` and run it with your configured environment.
It submits a unique task, runs one consumer and reads the committed result.
Use a dedicated test service name so it cannot take work from another app.

```python
import asyncio
from uuid import uuid4

from relayna import RelaynaService
from relayna.contracts import TaskEnvelope
from relayna.service import ServiceContext

spec = {
    "version": "1.0",
    "title": "Report",
    "description": "Return the supplied text.",
    "input_schema": {
        "type": "object",
        "properties": {"text": {"type": "string", "minLength": 1}},
        "required": ["text"],
    },
    "actions": [],
}
service = RelaynaService(
    name="sample-report", mode="standard", descriptor=spec,
    side_effects="read_only", output="text", cancellation=True,
)


async def handle(task: TaskEnvelope, context: ServiceContext) -> None:
    await context.publish_status(status="running")
    await context.publish_status(status="completed", result={"text": task.payload["text"]})


async def main():
    async with asyncio.timeout(15), service:
        await service.ping()
        task_id = await service.submit(uuid4().hex, {"text": "Hello"})
        while not await service.run_once(handle):
            await asyncio.sleep(0.05)
        record = await service.latest(task_id)
        assert record is not None
        print(record.event["result"]["text"])


if __name__ == "__main__":
    asyncio.run(main())
```

`submit` returns the task ID. Delivery may be asynchronous. `run_once`
returns false on an empty poll. `latest` returns a record with an `event`
dictionary or `None` before the first status. Terminal updates commit after
the handler returns. A successful standard handler with no terminal update
gets a default `completed` event.

## Serve the same handler with FastAPI

The application supplies `require_access`. Authenticate and authorize all
routes, including discovery, submission, status, history, SSE and cancellation.
In a separate API process omit the task group and keep the service context
open across requests. Run `run_forever` in the worker process with the same
service name, mode and backend.

```python
import asyncio
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI
from report import handle, service


def create_app(require_access):
    @asynccontextmanager
    async def lifespan(app):
        async with service:
            await service.ping()
            async with asyncio.TaskGroup() as tasks:
                tasks.create_task(service.run_forever(handle))
                try:
                    yield
                finally:
                    service.stop()

    app = FastAPI(lifespan=lifespan, dependencies=[Depends(require_access)])
    app.include_router(service.router())
    return app
```

`stop()` is synchronous and lets the current delivery finish. Join the
worker before exiting the service. Run one consumer per service instance.
Workers with the same service name compete in one logical group. Use
`RetryPolicy(max_retries=3, delay_ms=1000)` from `relayna.consumer` as
`retry_policy=` to enable retries. The default has no automatic handler
retries. The worker renews a 30-second lease by default. Set `lease_ms` to
change its duration. Set `cancel_check_seconds=None` to follow cancellation
events instead of polling every 0.25 seconds.

## Ask for approval

Pass an `InteractionDescriptor` or its dictionary. Use a separate service
name and the same input schema as the standard example. Implement
`authorize_interaction(request, task_id, command)` as an async function
that checks the authenticated principal, task ownership and action. Only
a literal `True` permits admission. The service retains the validated
command privately.

```python
from relayna.contracts import InteractionMeta

approval = {
    "name": "approve", "title": "Approve",
    "input_schema": {
        "type": "object",
        "properties": {"approved": {"type": "boolean"}},
        "required": ["approved"],
    },
}


def review_service(authorize_interaction):
    return RelaynaService(
        name="review", mode="interactive",
        descriptor=spec | {"title": "Review", "actions": [approval]},
        side_effects="read_only", cancellation=True,
        authorize_interaction=authorize_interaction,
    )


async def ask(context):
    state = InteractionMeta(
        revision=0, allowed_actions=["approve"],
        question={"id": "q1", "prompt": "Approve the submitted text?"},
    )
    await context.publish_interaction(status="waiting_for_approval", state=state)
    return state
```

Save the question ID and revision in shared application storage before
publishing. Keep the result private until approval. To release the worker,
call `await context.defer(delay_ms=1000)` and return. Resume from the
checkpoint on redelivery. Alternatively keep the lease and consume
`context.feedback(after=cursor)` with `contextlib.aclosing`.

For each retained update, use
`context.validate_interaction(update, descriptor=service.descriptor, state=state, conversation=service.conversation)`.
Handle `InteractionRejected` without advancing the revision. Persist each
decision, state and resolved feedback ID together. Publish the decision with
`context.publish_interaction_decision`. A declined approval ends in `failed`
without a result. Require explicit approval before completing.

Before successful completion of any interactive or conversational task, close admission at the last resolved feedback
ID. Here `resolve` is the application's idempotent decision and checkpoint
function. It must handle rejected or superseded commands too.

```python
from relayna import FeedbackPendingError


async def drain_and_seal(context, cursor, resolve):
    while True:
        for update in await context.feedback_history(after=cursor):
            await resolve(update)
            cursor = update.feedback_id
        try:
            return await context.seal_feedback(after=cursor)
        except FeedbackPendingError:
            continue
```

Start with `cursor=None`. The returned finalization ID is used by the
worker on completion. See [interaction checkpoints](interactive-tasks.md)
for recovery and decision patterns. Portable handlers catch the error
exported by `relayna`. Direct native workers keep their original exception.

## Add conversation features

Use `mode="conversational"` and supply `conversation=` with a
`ConversationDescriptor` or dictionary. For a service that accepts messages,
declare the `message` action with exactly one required string field `text`.

```python
def conversation_service(authorize_interaction):
    message = {"name": "message", "title": "Message", "input_schema": spec["input_schema"]}
    return RelaynaService(
        name="editor", mode="conversational",
        descriptor=spec | {"title": "Editor", "actions": [message]},
        conversation={
            "version": "1.0", "natural_language": True, "strategy": "live",
            "streaming": True, "revisions": True,
            "side_effects": "read_only", "output": "text",
        },
        side_effects="read_only", output="text",
        authorize_interaction=authorize_interaction,
    )
```

All conversation commands require `expected_revision`. Use `reply` for
a message reply, `stream_with_feedback` for interruptible rendering,
`publish_partial` for a replaceable prefix and `publish_snapshot` for a
committed version. Keep the interaction revision separate from the content
revision. Restore creates a new snapshot. A service with
`natural_language=false` can expose a conversation descriptor with no
message action. Expose a finish action only when the handler implements it.
Never infer consent to run an external operation from a message.

## Persistence and upgrades

RabbitMQ carries persistent dispatch tickets on a durable per-service
queue. Redis holds the task journal, pending dispatches, leases and receipts.
Startup resumes pending dispatch. Retained history and receipts need storage
until explicit offline cleanup. Monitor disk use and plan cleanup with all
writers stopped. Spooltail uses the service's `.tasks`, `.status`,
`.feedback` and `.cancel` topics and `.workers` group.

Both transports can redeliver after interruption. Keep application checkpoints
shared across replicas and make external effects idempotent by task and
revision. Drain in-flight work before changing backend. Use separate state
and registrations while migrating. Switching configuration does not move
tasks, cursors, receipts or checkpoints. Existing RabbitMQ topologies,
`StatusHub`, native Spooltail workers and legacy routers retain their own
APIs and storage. No conversion is applied to existing queues or Redis keys.

See the [HTTP API and capability reference](portable-api.md) and
[real backend checks](development.md#verify-portable-services).
