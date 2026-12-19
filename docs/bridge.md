# Wrap a legacy API or MCP tool with Relayna Bridge

An agent can submit a report request, disconnect and pick up the result
later. The original server receives a GET, POST or [MCP tool call](#call-an-existing-mcp-tool). Relayna
Bridge supplies task admission, a worker, status history and replayable
server-sent events through [the portable API](portable-api.md).
For incremental results, [consume SSE](#read-an-upstream-sse-feed) and
optionally [serve a WebSocket](#subscribe-over-websocket).
If the server returns a job ID before the report is ready, use
[JobBridge](#resume-an-external-job) to poll it across worker restarts.

Bridge requires SDK 1.19.0 or later. Use [SDK 1.19.1](releases.md#sdk-1191-and-relayna-bridge)
or later for approval workflows.
[Run the examples](bridge-quickstart.md) on either backend or choose the
integration that matches the operation. An ordinary request produces
lifecycle updates and one final result. Streaming deltas require an
upstream that provides them.

| What you have | What to use | What the worker does |
| --- | --- | --- |
| A repeatable GET or POST | [HTTPBridge](#configure-your-own-operation) | Validates input and maps plain text or one JSON field |
| A read-only MCP tool | [MCPBridge](#call-an-existing-mcp-tool) | Calls one configured tool over Streamable HTTP |
| A job ID followed by a status endpoint | [JobBridge](#resume-an-external-job) | Saves the handle and defers work between polls |
| An operation that changes state | [EffectBridge](#authorize-an-external-write) | Checks authorization, optionally asks for approval and reserves the write |
| A feed of text deltas | [SSEBridge](#read-an-upstream-sse-feed) | Checkpoints partial output and can resume a compatible feed |
| A trusted YAML or OpenAPI 3.1 definition | [http_from_yaml](#import-an-allowlisted-http-read) | Uses an HTTPBridge with a pinned method and destination |

Choose the agent interface separately. Use [portable HTTP and SSE](portable-api.md)
for submission, status and history. Add a [WebSocket subscriber](#subscribe-over-websocket)
for task updates, or [expose an MCP Tasks tool](#serve-a-bridge-tool-through-mcp-tasks)
for a cancellable, read-only text service. Only use read adapters when
repeating the same call is safe, including after a worker crash.

## Run the report demo

[Set up a disposable backend](bridge-quickstart.md#choose-a-backend)
in the SDK 1.19.1 checkout. Follow the setup through the broker of your
choice, then return here. Keep the exported variables in the shell
where you will start the Bridge application.

Start the demo upstream in a separate terminal. It waits ten seconds and
returns a JSON object. It has no broker, task IDs or stream.

```bash
.venv/bin/uvicorn --app-dir examples bridge_http:reports --host 127.0.0.1 --port 8091
```

In your configured shell, start the single-user application and keep
the generated token in the same shell. Both servers bind to loopback.

```bash
export BRIDGE_ACCESS_TOKEN="$(.venv/bin/python -c 'import secrets; print(secrets.token_urlsafe())')"
.venv/bin/uvicorn --app-dir examples bridge_http:create_app --factory --host 127.0.0.1 --port 8090 &
bridge_pid=$!
```

After startup, submit a report. The service returns HTTP 202 and the task
ID before the report finishes. Stop the stream with Ctrl+C after the
first `event: status` block. Copy the value from its `id:` line.

```bash
api=http://127.0.0.1:8090
auth="Authorization: Bearer $BRIDGE_ACCESS_TOKEN"
task="report-$(date +%s)"
curl -i -H "$auth" --json "{\"task_id\":\"$task\",\"payload\":{\"month\":\"2026-11\"}}" "$api/tasks"
curl -N -H "$auth" "$api/events/$task"
```

Resume from the copied ID, even after the upstream has finished. Expect
one completed event containing `result.text` equal to `Report for 2026-11`.
The upstream terminal should show a single POST. Compare the result with
the retained history. Use a fresh task ID for another run.

```bash
cursor='PASTE_THE_RUNNING_EVENT_ID'
curl -N -H "$auth" -H "Last-Event-ID: $cursor" "$api/events/$task"
curl -sS -H "$auth" "$api/status/$task"
curl -sS -H "$auth" "$api/history/$task"
```

### Submit from a Python agent

With both servers still running, save this as `report_agent.py` and run
`.venv/bin/python report_agent.py` in the shell with `BRIDGE_ACCESS_TOKEN`.
This is a second, independent report. The agent can exit after admission
and use the saved ID to check the result from a later session.

```python
import os
import time
from uuid import uuid4

import httpx

task_id = uuid4().hex
headers = {"Authorization": "Bearer " + os.environ["BRIDGE_ACCESS_TOKEN"]}
with httpx.Client(base_url="http://127.0.0.1:8090", headers=headers) as api:
    request = {"task_id": task_id, "payload": {"month": "2026-11"}}
    admission = api.post("/tasks", json=request)
    admission.raise_for_status()
    print("Accepted", admission.json()["task_id"])

    for _ in range(30):
        latest = api.get(f"/status/{task_id}")
        if latest.status_code != 404:
            latest.raise_for_status()
            event = latest.json()["event"]
            if event["status"] == "completed":
                print(event["result"]["text"])
                break
            if event["status"] in ("failed", "cancelled"):
                raise RuntimeError(event["status"])
        time.sleep(1)
    else:
        raise TimeoutError(f"Check task {task_id} again later")
```

Expect `Accepted <task-id>` and then `Report for 2026-11`. A status lookup
can return 404 before the first event. If the admission response is lost,
retry the same ID and payload. If the local wait expires, resume the
lookup by ID. The worker continues until the operation finishes or a
cancellation takes effect.

### Stop the demo

```bash
kill "$bridge_pid"
unset BRIDGE_ACCESS_TOKEN auth
```

Stop the upstream with Ctrl+C and [clean up the containers](bridge-quickstart.md#troubleshooting-and-cleanup).
The demo token grants access to every task in this one service.
For a shared service authorize each caller, operation and task separately,
including discovery, status, history, streaming and cancellation.

## Configure your own operation

See [the example](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_http.py)
for the full FastAPI lifespan. Use one new service name per operation.
Supply a standard descriptor with empty actions and a
[closed input schema](interactive-tasks.md#advertise-a-service).

```python
import os

from relayna.bridge import HTTPBridge
from relayna.consumer import RetryPolicy

bridge = HTTPBridge(
    name="stock-lookup",
    descriptor={
        "version": "1.0",
        "title": "Stock lookup",
        "input_schema": {
            "type": "object",
            "properties": {"sku": {"type": "string", "maxLength": 40}},
            "required": ["sku"],
        },
        "actions": [],
    },
    method="GET",
    url="https://inventory.internal/stock",
    headers=lambda: {"Authorization": "Bearer " + os.environ["INVENTORY_TOKEN"]},
    side_effects="read_only",
    result_field="availability",
    timeout_seconds=30,
    retry_policy=RetryPolicy(max_retries=1, delay_ms=1000),
)


async def worker():
    async with bridge.service, bridge:
        await bridge.service.run_forever(bridge.handle)
```

In a separate API process mount `bridge.service.router()` with your access
policy and open only `bridge.service`. Opening the bridge in a worker
loads the optional header provider once. Restart workers to rotate
credentials. Accept only deployment-controlled endpoints and header
providers. Headers can supply Authorization or X- fields. Keep secrets
out of descriptors, task inputs, public output and HTTP debug logs.

- GET encodes declared fields as query parameters. POST sends a JSON
  object. Parent lineage stays inside Relayna. Use POST for inputs that
  must stay out of URL logs. Fixed URLs use HTTPS except on loopback.
  Redirects, URL credentials, preset query strings and fragments are
  unsupported.
- Expect HTTP 200 and uncompressed UTF-8. With `result_field` select
  one nonempty string in a top-level `application/json` object. Omit it
  for nonempty `text/plain`. The entire response body is limited to
  65,536 bytes by default. Configure `max_response_bytes` up to 131,072.
  Only return text safe for every authorized reader of retained history.
- A worker runs one delivery at a time. Bound replicas to limit parallelism.
  The per-attempt timeout defaults to 60 seconds, including connection
  time. Connection establishment gets at most ten seconds. A long
  request can span several renewed leases.
- A `running` event with `meta.bridge.phase=requesting` means the worker is
  making the call. No progress percentage is inferred. With
  `cancellation=True`, cancellation stops local I/O. The upstream may
  finish independently. A disconnected reader leaves the task running.

## Handle failures

Retries default to zero. The service's retry policy covers connection
and transport failures, timeouts and HTTP 408, 429, 500, 502, 503 and 504.
There is no second retry loop in the HTTP client. When the worker
commits a Bridge failure, read `meta.bridge.code` on the failed event.

| Code | What to check |
| --- | --- |
| `invalid_input` | Payload or service mismatch on delivery, or an invalid request encoding |
| `worker_unavailable` | Open the bridge for the lifetime of the worker |
| `timeout` | Connection or total attempt deadline |
| `upstream_unavailable` | Transport or temporary HTTP failure after the retry budget |
| `upstream_rejected` | Other non-200 response, including redirects and partial results |
| `invalid_response` | Encoding, media type, JSON structure or missing text |
| `response_too_large` | Entire body exceeded the configured limit |

HTTP admission errors follow the [portable API](portable-api.md). On
uncertain admission retry the same ID and input. Do not submit another
task just to reconnect.

## Call an existing MCP tool

`MCPBridge` connects **from the worker to an MCP server** over Streamable
HTTP. Agents continue to use Relayna task IDs, status, history and SSE.
The server needs no task extension or queue. The SDK's separate
`relayna.mcp` dispatcher still invokes local callables.

### Run the MCP demo

Use the same disposable backend and environment as the HTTP demo. The
development environment from `make sync` includes the MCP client for
tests. For an application built from this checkout, install the
`bridge-mcp` extra on workers. API-only processes can import and
configure `MCPBridge` without it. For Spooltail also install the
`spooltail` extra and matching native client.

Start the example MCP server in a separate terminal.

```bash
.venv/bin/uvicorn --app-dir examples bridge_mcp:create_server --factory --host 127.0.0.1 --port 8092
```

In your configured shell, run the producer and worker with a fresh
service name so they have a dedicated queue.

```bash
BRIDGE_NAME="demo-mcp-$(date +%s)" .venv/bin/python examples/bridge_mcp.py
```

Expect a new task ID followed by `Report for 2026-11`. Stop the server
with Ctrl+C and clean up the test brokers. The
[example](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_mcp.py)
wraps only the `monthly` tool. To connect to another server, set the
endpoint and tool in trusted application configuration and match its
input schema. For example, this worker calls `stock` with one string
argument.

```python
import os

from relayna.bridge import MCPBridge

bridge = MCPBridge(
    name="inventory-mcp",
    descriptor={
        "version": "1.0",
        "title": "Stock lookup",
        "input_schema": {
            "type": "object",
            "properties": {"sku": {"type": "string"}},
            "required": ["sku"],
        },
        "actions": [],
    },
    server="https://inventory.internal/mcp",
    tool="stock",
    headers=lambda: {"Authorization": "Bearer " + os.environ["INVENTORY_TOKEN"]},
    side_effects="read_only",
)


async def worker():
    async with bridge.service, bridge:
        await bridge.service.run_forever(bridge.handle)
```

Mount `bridge.service.router()` with the same authorization policy as
the HTTP example. The endpoint and credential rules above also apply to
MCP. Treat client library logs as private. The MCP and HTTP libraries
can log connection details, session IDs and protocol messages.

### Check tool compatibility

The worker opens a new [MCP client](https://py.sdk.modelcontextprotocol.io/client/)
for every delivery. It negotiates the protocol, including the older
`initialize` handshake, and checks at most 16 pages of tools. Other tools
are never advertised through Relayna. The worker sends only declared
arguments. It closes the session before publishing a result.

- Configure a tool name of 1–128 letters, digits, underscores, dots or
  hyphens. Verify independently that the tool is safe to repeat. A server
  hint cannot authorize side effects.
- Match property names, scalar types, defaults, constraints and required
  fields. Titles, descriptions and required-field order can differ. Use
  the [flat schema subset](interactive-tasks.md#advertise-a-service).
  A tool returning nested data needs a separate mapping outside this adapter.
- Expect one nonempty text block without structured content or an output
  schema. The default result limit is 65,536 UTF-8 bytes. Set
  `max_result_bytes` up to 131,072. JSON responses and individual SSE
  events have a separate 1 MiB limit. Use uncompressed responses.
- The attempt deadline includes negotiation, discovery and invocation.
  On timeout, the client still tries to close an established session.
  Its DELETE request has separate five-second socket timeouts, so cleanup
  can delay the terminal status. A disconnect cannot undo a tool call.
  The worker can retry network failures, lost sessions, temporary HTTP
  failures and timeouts under the service retry policy. A retry starts
  fresh. The server might already have executed the first call.
  Reconnecting to Relayna SSE does not invoke the tool again.

In addition to the shared failure codes above, inspect `meta.bridge.code`
for these MCP outcomes. Tool error text and JSON-RPC diagnostics stay
out of public status and history.

| Code | What to check |
| --- | --- |
| `tool_not_found` or `ambiguous_tool` | The configured name must match exactly one tool |
| `discovery_limit` | The listing exceeded the page limit or repeated a cursor |
| `unsafe_tool` | Server annotations indicate a write or destructive operation |
| `schema_mismatch` | The tool's inputs changed or use unsupported schema keywords |
| `unsupported_result` | The tool declares an output schema or returns something other than one text block |
| `tool_error` | The tool returned an MCP error result |
| `protocol_error` | The session failed negotiation or returned a protocol error |

## Resume an external job

Use `JobBridge` for a **read-only** report that has a submit endpoint
and a separate status endpoint. The agent uses the usual task ID, status,
history and SSE routes. Only the worker needs the upstream credentials,
job handle and checkpoint store.

### Run the job demo

Follow the [backend setup](bridge-quickstart.md#choose-a-backend)
in the worker shell. The demo uses
a disposable standalone Redis instance for checkpoints on either backend.
Set `BRIDGE_REDIS_URL` to its private URL. When testing on RabbitMQ you
can use the same instance as `RELAYNA_REDIS_URL`.

For Spooltail use broker image `ghcr.io/relayna/relayna-spooltail:0.1.0`
with a fresh disposable volume and run
`.venv/bin/relayna-install-spooltail --version 0.1.0` after syncing.
The default 0.0.8 client cannot defer and the worker rejects it on entry.
A Spooltail worker checkpoints the task and defers it for one millisecond
before the first submission. This checks the broker can count deferrals
even when a newer client connects to an older server.

Start the loopback report server in a separate terminal.

```bash
.venv/bin/uvicorn --app-dir examples bridge_jobs:reports --host 127.0.0.1 --port 8093 --no-access-log
```

In the configured worker shell run the following commands.

```bash
export REPORT_TASK_ID="report-$(.venv/bin/python -c 'import uuid; print(uuid.uuid4().hex)')"
.venv/bin/python -I examples/bridge_jobs.py
```

Expect the task ID followed by `Report for 2026-11`. Rerun the Python
command with the same ID to retrieve the same result. The demo keeps
its upstream jobs in memory. Leave that server running while restarting
the worker. A production upstream must retain the mapping durably.

### Bind a submit and a poll callback

[The example](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_jobs.py)
passes worker-owned async callbacks to `JobBridge`. Configure a fixed
deployment name and operation version, plus the service name, descriptor
and `side_effects="read_only"`. Keep addresses, credentials and idempotency
headers under operator control. Give the callbacks bounded connections
and responses and disable automatic resends. Keep job IDs out of logs.

- `submit(arguments, request_key)` receives only declared arguments and a
  stable request key. Return a private, printable string handle of up to
  1,024 characters. Set `idempotent_submit=True` only when sending the same
  key again returns the same job for the entire recovery window.
- Alternatively supply `reconcile(request_key)`. If a worker left behind
  a submission intent, the next worker calls this lookup. Return the
  accepted job's handle or `None` if the outcome is unknown. The lookup
  takes precedence on recovery if both mechanisms are configured.
  Bridge will never guess that a missing response means a job is safe to
  create again.
- `poll(handle)` returns `JobPending()`, `JobPending(progress=42)` for an
  observed integer percentage, or nonempty public text. Text is limited
  to 65,536 UTF-8 bytes by default, configurable up to 131,072 bytes.
  The worker saves the result before asking the broker to commit it.
  A replacement can finish that commit even after the deadline.

Each delivery performs at most one upstream call. While waiting, the
worker saves the next due time and returns the lease via `context.defer`.
The default interval is five seconds. A poll counts toward `max_polls`
(default 120) before I/O, even if the worker crashes. The absolute
`timeout_seconds` budget (default 900) includes subsequent delays and
retries. Keep worker clocks synchronized. A callback exception uses the
service retry budget, zero by default. A voluntary deferral costs no retry.
Cancellation stops local work and future polling once observed. It cannot
confirm that the remote job stopped.

### Protect and restore checkpoints

Pass `RedisCheckpointStore(redis_client)` a shared `redis.asyncio.Redis`
client and close it in the application lifespan. Use a private, durable
store with AOF persistence, no eviction, bounded socket timeouts and
access restricted to workers and recovery operators. Records under
`relayna:bridge:<deployment>:<service>:<task_id>` contain the private job
handle and final text. They have no automatic expiry. A custom
`CheckpointStore` must provide consistent reads and durable atomic
compare-and-set on exact strings. An expected value of `None` means
create only if absent.

Keep data through the longest retry, replay and reconciliation window.
Use a fresh service name for an incompatible operation. Drain old workers
or keep a compatible pool until existing jobs finish. Never reuse a task ID
for different input. Back up the checkpoint namespace together with the
matching service state. Test restores in an isolated environment.

| Failure code in `meta.bridge.code` | Recovery |
| --- | --- |
| `outcome_unknown` | Check the upstream by the saved request key. Confirm the outcome before authorizing a new task. |
| `checkpoint_missing`, `checkpoint_mismatch` | Pause the service. Verify the deployment, version and input. Restore consistent records and reconcile with the upstream before resuming. |
| `checkpoint_unavailable`, `checkpoint_conflict` | Check storage and worker ownership. A stale update cannot replace a newer record. |
| `poll_limit`, `timeout` | Inspect the upstream job and its deadline. The worker stops polling. |
| `upstream_unavailable`, `invalid_response`, `response_too_large` | Check the poll callback, response mapping, configured limits and retry budget. |

A terminal failure remains in Relayna history. Restoring a checkpoint
alone does not reopen a completed or failed task. Never clear a checkpoint
to force submission of an uncertain job.

## Authorize an external write

Use `EffectBridge` for one fixed operation that changes external state.
For example, a shipping API accepts a POST and immediately schedules a
shipment. If the response disappears, repeating that POST could schedule
two shipments. Bridge reserves the write durably before dispatch. By
default, a replacement worker treats a reservation with no result as
an unknown outcome and stops.

### Try an approval

Configure a disposable backend and set `BRIDGE_REDIS_URL` to your private
checkpoint store, as in the [job demo](#resume-an-external-job). On
Spooltail, approval waits need the **0.1.0 broker and client** for deferred
delivery. Run `.venv/bin/relayna-install-spooltail --version 0.1.0` after
syncing. Use a unique service name for this single-user demo and keep
other workers off its queue.

```bash
BRIDGE_NAME="ship-demo-$(date +%s)" .venv/bin/python -I examples/bridge_effects.py
```

Enter `y` to schedule one simulated shipment. Any other answer denies
the operation and produces `failed` with `meta.bridge.code=approval_denied`.
[The example](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_effects.py)
uses two in-process HTTP applications. Only the configured broker and
checkpoint store receive network traffic. It trusts one generated task
ID, one known order and a temporary reviewer token.

### Configure the worker and API

Pass `side_effects="external"`, an input descriptor with `actions=[]`,
a deployment name, an operation version and a shared
[checkpoint store](#protect-and-restore-checkpoints). Discovery reports
the external effect. Every worker and API instance must use the same
configuration and store. Run the worker inside `async with bridge.service, bridge` and call `await bridge.service.run_forever(bridge.handle)`.

- Implement `async authorize(task_id, arguments)` against a trusted grant
  for this exact task and input. Return `True` to permit dispatch. The
  worker rechecks this policy before each attempt. An exception, timeout
  or any other return value blocks the call. Use a trusted identity store
  for grants. A task ID supplied by a client is insufficient proof.
- Set `approval_prompt` to a public question and supply
  `async authorize_interaction(request, task_id, command)` to verify the
  reviewer and task access. Show the reviewer the exact operation and
  arguments from a trusted record before they decide. The public prompt
  is fixed for this service. Bridge adds the `approve` action. If the
  worker policy alone suffices, explicitly set `approval_prompt=None` and
  omit `authorize_interaction`. This selects standard mode.
- Implement `async dispatch(arguments, request_key)` with one call to the
  fixed destination. Keep credentials in the worker. Disable automatic
  client retries and redirects. Return only public, nonempty text
  (65,536 UTF-8 bytes by default, at most 131,072). Bridge saves the text
  before publishing completion. The callback can wrap an HTTP call or
  an existing tool client.
- Mount `bridge.service.router()` behind application authentication and
  per-task authorization for submission, lookup, replay and cancellation.
  Keep broker and store access private. Raw broker messages bypass the
  API's access and cancellation checks.

In interactive mode, follow the task until `waiting_for_approval`. Read
`meta.interaction.question.id` and `meta.interaction.revision`. POST the
following shape to `/tasks/{task_id}/interactions` with those values and
a fresh interaction ID. Reuse the same ID and body for a transport retry.

```json
{
  "interaction_id": "review-42",
  "action": "approve",
  "question_id": "replace-with-current-question-id",
  "expected_revision": 0,
  "input": {"approved": true}
}
```

A 202 receipt means the broker accepted the reply. Follow status for
the worker's decision. A missing revision, stale revision or mismatched
question cannot grant permission. The worker records the decision against
the task payload and operation version, then seals the feedback journal.
An accepted, valid denial before sealing overrides approval. Extra
approvals never authorize a second operation. The worker returns the
lease between checks (`approval_check_ms=1000` by default).
`deadline_seconds` defaults to 3,600 from the first checkpoint and includes
approval time. The per-call timeout defaults to 60 seconds.

From SDK 1.19.1, each status for an approval-enabled write carries
`meta.interaction.revision`. The question starts at `0`. A valid approval
or denial records a decision at `1`. A rejected reply leaves the revision
unchanged. For example, after approval the `running` event includes

```json
{
  "meta": {
    "bridge": {"phase": "dispatching"},
    "interaction": {"revision": 1}
  }
}
```

Revision `1` alone cannot tell you whether the reviewer approved the write.
Check the terminal status. A denial ends with `failed` and
`meta.bridge.code="approval_denied"`. Resume history or SSE with the last
`event_id`. Multiple events can share one revision. When reading older
1.19.0 history, keep the last known revision if a later event omits it.

Use `POST /tasks/{task_id}/cancel`. A successful cancellation reserves
the same checkpoint that dispatch needs, so a worker cannot start the
write even if broker notification is delayed. A 409 means the request
did not win, for example because dispatch was already reserved. Check
the task status before acting. Cancellation cannot undo a remote change.

### Reconcile uncertain writes

Leave `idempotent=False` unless the upstream durably deduplicates the
provided key for the full recovery window and returns the same result.
Only then set `idempotent=True`, pass `request_key` unchanged to that
upstream on every attempt and configure a bounded `RetryPolicy`. A lost
lease can cause redelivery even with zero configured retries.

If a response is lost, invalid or too large, or the worker cannot record
the result after sending, look for `failed` with
`meta.bridge.code=outcome_unknown`. Treat an unfinished reservation the
same way. **Stop automatic resubmission.** Preserve the checkpoint and
use its private `request_key`, task ID and business identifiers to inspect
the upstream ledger. Record the verified outcome. If the write succeeded,
use that result. If an operator confirms it never ran, create a new task
with a fresh authorization and any required approval. If still uncertain,
keep it blocked for manual reconciliation. Never delete a reservation to
force a retry.

On `checkpoint_mismatch`, `checkpoint_unavailable`, `checkpoint_conflict`
or `feedback_gap`, inspect storage, ownership and retained history before
resuming. Back up service state and checkpoints together. Resume only
after verifying their consistency with the upstream. A restored checkpoint
cannot reopen a terminal task.

## Read an upstream SSE feed

[Run the stream demo](bridge-quickstart.md#resume-a-stream) to see a
worker recover from an early EOF and a reader reconnect independently.

Use `SSEBridge` when the original service already emits **text deltas**
on a fixed GET endpoint. For a blocking API that only returns a final
answer, keep using [HTTPBridge](#configure-your-own-operation). Both
provide task admission, status history and the agent-facing SSE route.

The following worker accepts one string and reads an upstream event
stream. Supply the private Redis URL and a trusted endpoint in the
worker environment. Keep the service and store configuration identical
across replacements.

```python
import asyncio
import os

from redis.asyncio import Redis

from relayna.bridge import RedisCheckpointStore, SSEBridge
from relayna.consumer import RetryPolicy


async def run_worker():
    async with Redis.from_url(os.environ["BRIDGE_REDIS_URL"], socket_timeout=5) as db:
        bridge = SSEBridge(
            name="live-report",
            descriptor={
                "version": "1.0",
                "title": "Live report",
                "input_schema": {
                    "type": "object",
                    "properties": {"month": {"type": "string"}},
                    "required": ["month"],
                },
                "actions": [],
            },
            deployment="reports",
            operation_version="1",
            checkpoints=RedisCheckpointStore(db),
            side_effects="read_only",
            url=os.environ["REPORT_FEED_URL"],
            resume=True,
            retry_policy=RetryPolicy(max_retries=2, delay_ms=500),
            cancellation=True,
        )
        async with bridge.service, bridge:
            await bridge.service.run_forever(bridge.handle)


asyncio.run(run_worker())
```

The upstream receives `?month=2026-11`. It must return HTTP 200,
`text/event-stream`, identity encoding and UTF-8 with LF or CRLF line
endings. Each event ends with a blank line. This response completes
with `November report`. The space after the first colon is SSE framing.
The second space in `data:  report` belongs to the text.

```text
id: 1
event: delta
data: November

id: 2
event: delta
data:  report

event: done
data:

```

Only send public text. Each nonempty delta becomes a `running` event with
`meta.bridge.phase="streaming"`, `sequence` and `delta`. Assemble deltas by
sequence per task and treat the final `completed` result as authoritative.
An empty `done` event after at least one delta commits the accumulated text.
Closing the connection alone never completes the task.

Enable `resume=True` **only** if the feed guarantees a stable stream for
the same arguments, numbers deltas consecutively from 1 and accepts
`Last-Event-ID` as an exclusive cursor. After a disconnect, a replacement
uses the saved sequence within the retry budget and original deadline.
Missing, repeated or skipped IDs fail with `stream_gap`. By default
`resume=False` and an early disconnect fails with `stream_interrupted`.
The [checkpoint rules](#protect-and-restore-checkpoints) apply to both
modes. A checkpoint holds partial output and the last delta length so a
worker can repair an interrupted progress update.

The default deadline is 60 seconds across attempts. `max_events` limits
deltas to 128 by default and at most 1,024. `max_response_bytes` limits
both the raw bytes per connection (including framing and comments) and
the combined UTF-8 result to 65,536 bytes by default and at most 131,072.

## Subscribe over WebSocket

The [WebSocket reader](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_stream.py)
shows how to encode the last processed event ID and reconnect with an
authorization header.

Mount `status_websocket_router(service, authorize=...)` separately from
`service.router()`. Connect to `/ws/{task_id}` with an optional `after`
query value containing the last **Relayna** event ID. Use WSS in
production. Authenticate the handshake and check the browser Origin,
service, tenant and task in the async authorization callback. Only a
literal `True` permits subscription. A rejected handshake reads no events.
Keep credentials out of URLs. Recheck access on each reconnect.

The server sends JSON frames with `event` and `data` in the same order as
SSE. Expect `ready`, then `status` frames with the original event IDs.
A `gap` gives the earliest retained ID. Fetch authorized history and
reconnect from a valid cursor. A terminal status ends the stream.
The route accepts no client messages after the handshake. It keeps one
broker read in flight, waits at most five seconds per send by default,
and disconnects slow clients with code 1013. Reconnect with the last
processed ID after a disconnect or service error.

For a FastAPI application that already authenticates WebSocket
connections, the route can use the authenticated principal from that
middleware. Supply the application's trusted origin and task policy.

```python
from relayna.bridge import status_websocket_router


async def authorize_socket(socket, task_id):
    if socket.headers.get("origin") != trusted_origin:
        return False
    return await can_read_task(socket.user, bridge.service.name, task_id)


app.include_router(status_websocket_router(bridge.service, authorize=authorize_socket))
```

The API owns the same open service used by the portable router.
A client can switch between SSE and WebSocket using the same event ID.
Upstream delta IDs stay on the worker side. Use `data.event_id` from
a status frame as the client cursor.

## Import an allowlisted HTTP read

Use the `bridge-yaml` extra. [Run the offline example](bridge-quickstart.md#validate-a-configuration-offline)
to compare both formats with the same input. Pin one
approved operation in application code. Read the file locally. The
loader does no remote resolution and takes credentials only through
the worker's existing `headers` callback.

```python
from pathlib import Path

from relayna.bridge.config import http_from_yaml

bridge = http_from_yaml(
    Path("report.yaml").read_text(encoding="utf-8"),
    operation_id="report",
    method="POST",
    url="https://reports.example/monthly",
    side_effects="read_only",
)
```

The following `report.yaml` creates an HTTPBridge for a read-only JSON
POST returning plain text. The operator-selected ID becomes both the
service name and title. The manifest cannot change the method or URL.

```yaml
operationId: report
method: POST
url: https://reports.example/monthly
inputSchema:
  type: object
  properties:
    month: {type: string, maxLength: 7}
  required: [month]
  additionalProperties: false
```

You can also supply one OpenAPI 3.1 operation in YAML or JSON. Export a
single fixed path from the upstream document. For GET, replace the POST
body with a `parameters` list of query entries, each with `name`,
`in: query`, an explicit boolean `required` and a scalar `schema`.

```yaml
openapi: 3.1.1
info: {title: Reports, version: "1"}
servers:
  - url: https://reports.example
paths:
  /monthly:
    post:
      operationId: report
      requestBody:
        required: true
        content:
          application/json:
            schema:
              type: object
              properties:
                month: {type: string, maxLength: 7}
              required: [month]
              additionalProperties: false
      responses:
        "200":
          description: Report text
          content:
            text/plain:
              schema: {type: string}
```

This narrow importer accepts strings, integers and booleans with
applicable length and range bounds. It rejects unknown fields, header
parameters, credential fields, inline defaults, references, duplicate
keys, YAML tags and aliases. Limit the file to 128 KiB and 16 collection
levels. Use a fixed HTTPS URL without credentials, query or fragment.
Only import trusted definitions and review the selected input fields
and upstream read-only guarantee before deployment.

## Serve a Bridge tool through MCP Tasks

[Run the MCP Tasks example](bridge-quickstart.md#offer-a-report-as-an-mcp-task)
to submit a report from an agent and follow it through completion.
This optional server lets an agent call one standard, cancellable,
read-only text service. Install the `bridge-mcp` extra. The
[2026-07-28 Tasks extension](https://tasks.extensions.modelcontextprotocol.io/specification/2026-07-28/tasks)
uses a different interface from the [outbound MCP client](#call-an-existing-mcp-tool).
The worker can use any compatible Bridge read adapter.

```python
from relayna.bridge import RedisCheckpointStore
from relayna.bridge.tasks import task_server


async def principal(ctx):
    # Resolve and authorize the caller in trusted application code.
    return await authenticated_user_id(ctx.request, bridge.service.name)


server = task_server(
    bridge.service,
    deployment="reports",
    owners=RedisCheckpointStore(db),
    principal=principal,
    ttl_ms=3_600_000,
)
app = server.streamable_http_app(json_response=True)
```

Serve this ASGI app behind authentication. Keep the Redis client and
service open for the entire application lifespan. The transport exposes
`/mcp`. Protect discovery at the HTTP boundary too. Return a stable,
tenant-scoped user ID from `principal` after verifying access, or
`None` to deny. Protect any separate portable routes independently.

1. Check `server/discover` for `io.modelcontextprotocol/tasks`. Declare
   this extension in the client's capabilities on **each** request.
   Use the 2026-07-28 protocol. A tool call without support receives
   `-32021` before submission.
2. Use `tools/list` and `tools/call` with the advertised name and input.
   Bridge saves ownership, admits the task and verifies lookup before
   returning `resultType: task`. Save the returned `taskId`.
3. Poll `tasks/get` at the suggested interval. A completed tool result
   carries text. Check `result.isError` for a failed operation. Use
   `tasks/cancel` for cooperative cancellation and poll for the actual
   outcome. The response acknowledges the request.
4. Lookup and cancellation require the same identity. An expired,
   unknown or foreign task returns the same error. Keep task records and
   private owner mappings for at least the advertised lifetime. Expiry
   limits MCP access. Arrange cleanup separately after the recovery window.

This server supports polling only. Use the portable interaction API for
approval workflows.

## Verify Gateway and Studio compatibility

Register the portable service URL and protect its routes with the
application's service and task policy. Gateway and Studio can continue
to use `/relayna/capabilities`, `/status/{task_id}` and
`/history/{task_id}?after=...`. For SSE replay forward the
`Last-Event-ID` header to `/events/{task_id}`. Keep the optional MCP and
WebSocket endpoints behind their own authenticated routes.

The SDK's `tests/bridge/test_consumers.py` exercises these request and
response shapes against live workers on both backends. It uses the
Gateway portable-service and Studio federation fixtures at the service
boundary. Test proxy credentials and network routing separately in
your deployment.
