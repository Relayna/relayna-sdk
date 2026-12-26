# Spooltail backend

Relayna uses RabbitMQ and Redis by default. The optional Spooltail backend provides single-task submission, workers, and per-task status and results through Spooltail's native Python gRPC client.

For a complete local run, start with the [Spooltail quickstart](quickstart-spooltail.md).
This guide uses SDK 1.17.0 with client and broker 0.0.8. Check the
[capability differences](#capability-differences) before switching a service.

## Install and start Spooltail

[Install the SDK](releases.md#install-a-release) in your application environment.
You also need the native client and a running Spooltail broker. The optional
`relayna[spooltail]` extra provides WebSocket support for steering.
To install the native client, put `uv` and an authenticated GitHub CLI on
`PATH` and run the following command in the same environment.

```bash
relayna-install-spooltail
```

The command downloads the official `relayna-spooltail` 0.0.8 wheel, verifies its SHA-256 digest, and installs it into the Python environment that runs the command. For automated deployment, run it after your environment sync and supply `GH_TOKEN` with read access to the Spooltail repository's contents. [Spooltail SDK release](https://github.com/Relayna/relayna-spooltail/releases/tag/v0.0.8)

For repeated installs across local environments, use a private cache directory.
The first install downloads the wheel. Later installs verify a temporary copy
against the same pinned digest before passing it to `uv`. A damaged copy
triggers a fresh download. Without `--cache-dir`, each run downloads the wheel.

```bash
relayna-install-spooltail --cache-dir "$HOME/.cache/relayna/spooltail"
```

The cache keeps one wheel per requested version. Remove the directory to
clear it. A cache hit avoids the GitHub request. Installing dependencies
can still require network access.

Enable the broker's gRPC listener. The snippet below assumes the broker has been built with `cargo build --release --locked` from the Spooltail `v0.0.8` tag and runs on the same host as your application. Run it from that Spooltail checkout root with a fresh, disposable `./data` directory. Stop the foreground broker with Ctrl+C when done.

```bash
SPOOLTAIL_DATA=./data \
  SPOOLTAIL_LISTEN=127.0.0.1:7474 \
  SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 \
  SPOOLTAIL_GRPC_TLS=off \
  ./target/release/spooltail
```

The examples use plaintext on loopback. For TLS, set `SPOOLTAIL_GRPC_TLS=on` on the broker and configure `SPOOLTAIL_GRPC_TLS_CERT` and `SPOOLTAIL_GRPC_TLS_KEY`. Leave the client's `tls` at its default of `True` and pass the trusted CA as PEM bytes using `root_certificates` if needed. This broker revision supports server TLS and has no client authentication. Use a trusted network.

## Use Spooltail as infrastructure

Spooltail stores the task, its work lease, and its status history. A service can submit tasks over gRPC with `spooltail_task_event()` or over HTTP with the SDK router. Workers use gRPC to claim, renew, and settle leases. Use `run_once()` for a one-delivery job or `run_forever()` for a resident worker. A successful worker settlement commits the terminal result to the status topic, where another process can retrieve it after the worker exits.

### Wait for work in a resident worker

Use `await consumer.run_forever(claim_wait_ms=5000)` to wait at the broker for up to five seconds per claim. The broker wakes the claim when a task becomes eligible, including delayed retries and expired leases. On an empty timeout the worker opens another claim immediately. Transient RPC failures use `idle_retry_seconds` as backoff.

`claim_wait_ms` accepts integers from 0 to 30,000. The default of zero uses polling, and `run_once()` always claims immediately for one-shot jobs such as KEDA ScaledJobs. `stop()` lets an outstanding claim finish and processes any delivery it acquires. Blocking claims can reduce the time an idle worker takes to pick up new work.
Stopping an idle worker may take the rest of the claim interval. Leave room in
your shutdown budget for that wait and for processing a final delivery.

Positive waits require Spooltail 0.0.8 or later for both the broker and native Python client. The 0.0.8 client receives gRPC `UNIMPLEMENTED` when it requests a blocking claim from an older broker.

| Configure | Purpose |
| --- | --- |
| `SPOOLTAIL_DATA` | Broker journal and index directory. Mount persistent storage here to recover records and leases after a broker restart. |
| `SPOOLTAIL_GRPC_LISTEN` | Native client endpoint for task submission, workers, status history, and feedback history. The example uses port `7443`. |
| `SPOOLTAIL_LISTEN` | HTTP and WebSocket listener. The example uses port `7474` and connects to `/ws` for progress and steering. |
| Work topic and worker group | Keep these names stable across worker deployments so replacements can reclaim existing work. Workers that share a group compete for the same claims. |
| Status and feedback topics | Configure a distinct topic for each. Retain their records through the expected worker recovery window. Steering is opt-in per service. |

The producer, worker, and progress client can run independently. Keep the broker endpoints private and expose the SDK service when callers need authenticated access. See [submit tasks over HTTP](#submit-tasks-over-http) and [send live feedback](#send-live-feedback).

## Run a worker and submit tasks

From the SDK checkout, run the example against the local broker.

```bash
python examples/quickstart_spooltail.py
```

Each invocation doubles 21 and prints the task ID, `completed` and a result
of 42. The script waits up to 15 seconds. For a different endpoint, set
`SPOOLTAIL_TARGET` to the gRPC host and port. Set `SPOOLTAIL_TLS=on` for TLS.

Use the same broker target and topics in publishers, workers and status
readers. Workers in the same group compete for tasks. Separate groups receive
independent deliveries. Use a distinct topic pair for each application.

For a one-shot demo, isolate each run on its own topics so that `run_once()`
claims the task you just published.

```python
import asyncio
from uuid import uuid4

from relayna_spooltail import SpooltailClient

from relayna.contracts import TaskEnvelope
from relayna.spooltail import (
    SpooltailTaskConsumer,
    SpooltailTaskContext,
    spooltail_task_event,
    wait_for_spooltail_task,
)


async def handle(task: TaskEnvelope, context: SpooltailTaskContext) -> None:
    result = {"doubled": task.payload["number"] * 2}
    await context.publish_status(status="completed", result=result)


async def main() -> None:
    task = TaskEnvelope(task_id=uuid4().hex, payload={"number": 21})
    work = f"demo.tasks.{task.task_id}"
    status = f"demo.status.{task.task_id}"
    async with (
        asyncio.timeout(15),
        SpooltailClient("127.0.0.1:7443", tls=False) as client,
    ):
        worker = SpooltailTaskConsumer(
            client=client, handler=handle, task_topic=work, status_topic=status
        )
        await client.publish(work, spooltail_task_event(task))
        if not await worker.run_once():
            raise RuntimeError("No task was available")
        event = await wait_for_spooltail_task(client, status, task.task_id)
        print(event.status, event.result)


asyncio.run(main())
```

For retries, import `RetryPolicy` from `relayna.consumer` and pass
`retry_policy=RetryPolicy(max_retries=2, delay_ms=1_000)` to a resident
worker. A delayed retry requires a subsequent claim.

In a worker service, await `worker.run_forever()` instead of `run_once()`. Call `worker.stop()` and await the loop before exiting the native client's context. Each loop handles one lease at a time. Run more workers in the same group for concurrency. In production, the publisher and worker can use independent connections. Create each native client on the asyncio loop that uses it.

Use a new task ID for each independent execution. Spooltail deduplicates by topic, task ID, and event ID. `spooltail_task_event` defaults the work event ID to `"task"`. If a publish response is lost, pass the same serialized event to the native client again. Spooltail returns the original offset for a duplicate with identical content.

## Read status and results

Use the native client's `latest(status_topic, task_id)` for the latest retained record, including a terminal result in `record.event`. Use `history(status_topic, task_id, after=event_id)` for a history page. The broker returns at most 64 records in chronological order. Pass the last event ID as the next page's exclusive cursor until a page is empty. An expired or unknown cursor raises the native SDK's `CursorGapError`. For Python subscriptions, use the native `subscribe(status_topic, task_id, after=event_id)` method.

A FastAPI service can open the native client in its lifespan and install Relayna's latest-status and SSE routes. The router calls the supplied getter while serving requests.

```python
from contextlib import asynccontextmanager

from fastapi import FastAPI

from relayna.spooltail import create_spooltail_status_router
from relayna_spooltail import SpooltailClient


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with SpooltailClient("127.0.0.1:7443", tls=False) as client:
        await client.ping()
        app.state.spooltail = client
        yield


app = FastAPI(lifespan=lifespan)
app.include_router(create_spooltail_status_router(get_client=lambda: app.state.spooltail))
```

`GET /status/{task_id}` returns `{"task_id": ..., "event": ...}`. It returns 404 until a status event is recorded. `GET /history/{task_id}?after=<event_id>` returns one broker page in append order as `{"task_id": ..., "count": ..., "events": [...]}`. Omit `after` to start at the first retained event. Request the next page using the last event ID until a page is empty. An unavailable cursor returns HTTP 410 with `{"detail":{"earliest_event_id": ...}}`. The RabbitMQ stream-based `/history` route uses stream offsets.

`GET /events/{task_id}` accepts `Last-Event-ID` for exclusive SSE replay. Ignore the initial `ready` control frame and the comment sent every 15 seconds during idle periods. Neither advances the event cursor. Set proxy idle timeouts above this interval. The stream ends when it delivers `completed`, `failed`, or `cancelled`. Close the SSE connection after a terminal event or a `gap` event. After a gap, read latest status or restart replay with no cursor. The SDK assigns each worker claim an opaque `attempt_id` and includes it in that attempt's progress and terminal events.

`GET /relayna/broker` reports the broker's process-local `payload_reads` and `recovered_frames` counters. A configured `SPOOLTAIL_BROKER_VERSION` supplies an optional display label. The native API does not identify its broker version.

## Submit tasks over HTTP

Pass `task_topic` and `service` to `create_spooltail_status_router` to enable `POST /tasks`. Use a distinct task topic and status topic for each service and keep both available for the desired retry and replay windows. The service and topics are deployment settings.

- Supply a `task_id` matching `[A-Za-z0-9][A-Za-z0-9._~-]{0,255}` and a JSON object `payload`.
- Optional fields are `service`, `task_type`, `correlation_id`, `created_at`, and `spec_version`. Supply an RFC 3339 timestamp with a timezone when setting `created_at`. `spec_version` defaults to `"1.0"`.
- A supplied service must match the configured service. An omitted or null service resolves to that configured value. The server chooses the work event ID.
- The endpoint returns HTTP 202 with `{"task_id": "..."}` after the broker accepts the task. Equivalent retries return the same response and preserve the first event and its timestamp. A different submission for the same ID returns HTTP 409 with a `detail` message. To repeat work deliberately, submit with a new ID. When retrying with an explicit timestamp, use the original timestamp.

### Cancel a task

With a broker that supports terminal `cancelled` completion, configure a separate `cancel_topic` on both the SDK router and every worker. The reference service reads it from `RELAYNA_CANCEL_TOPIC`. Keep it distinct from the work and status topics.

`POST /tasks/{task_id}/cancel` accepts an empty request body and returns HTTP 202 with `{"task_id": "..."}` after durable acceptance of the cancellation intent. It returns 404 for an unknown task and 409 if terminal status was observed before acceptance. Equivalent requests before settlement share one intent. The worker checks for intent before and during a handler, lets the handler clean up, and completes its lease with terminal `cancelled`. Read latest status to see the winning result when cancellation races normal completion. SSE also terminates on delivery of `cancelled`. Async local handlers should yield during long-running work and use `finally` for cleanup.

To avoid polling during work, pass `cancel_check_seconds=None` to
`SpooltailTaskConsumer` with a configured `cancel_topic`. Give the worker
permission to subscribe to that topic. After checking for a queued intent,
the worker subscribes from retained history so a request arriving during
startup also interrupts the handler. Losing this subscription aborts the
attempt without settling its lease. The default still checks every 0.25
seconds. See [streaming with feedback](interactive-tasks.md#interrupt-a-stream)
for cancelling downstream work.

#### Select a cancellation mode

The request accepts an optional JSON body such as `{"mode":"auto"}`. An empty body and `{"mode":"graceful"}` are equivalent. A valid mode that the service does not support returns HTTP 422. Discover opt-in modes in `GET /relayna/capabilities` under `spooltail.cancel.graceful.v1`, `spooltail.cancel.hard.v1`, and `spooltail.cancel.auto.v1`. A service advertising only `spooltail.cancel.v1` supports graceful requests.

In Python, call `await request_spooltail_cancellation(http, task_id, mode="auto")` with an `httpx.AsyncClient` configured with the service base URL and credentials. The operation returns after HTTP acceptance and raises `httpx.HTTPStatusError` for rejected requests.

| Mode | Worker behavior |
| --- | --- |
| `graceful` | Interrupts a cooperative async handler and waits for cleanup. For `SpooltailProcessProfile`, sends `SIGTERM` and waits for the process to exit. |
| `hard` | Skips queued work or sends `SIGKILL` to a running `SpooltailProcessProfile` child. The worker confirms exit before committing `cancelled`. |
| `auto` | Starts with `SIGTERM` on the process profile and escalates after `cancel_grace_seconds` if the child is still running. A local handler only supports cooperative cleanup. |

Opt in by installing `relayna[spooltail]` alongside the native gRPC client. Use a broker with atomic `send_control`, such as Spooltail 0.0.7. Pass its trusted `ws://` or `wss://` `/ws` URL as `spooltail_ws_url`, a dedicated `cancel_topic`, and `cancel_modes=("graceful", "hard", "auto")` to the router. Configure every worker for that service with the same cancellation topic and a supported execution profile. The WebSocket endpoint is independent of the gRPC target. Standalone graceful cancellation prefers the broker's cancellation RPC when supported by both the installed native client and the broker, and otherwise uses the legacy intent append.

Extended requests atomically store their mode under event ID `cancel`. The first mode wins. Retrying the same mode returns the original acceptance while the broker retains the work and request. A different mode returns HTTP 409. If HTTP 503 reports uncertain delivery, repeat the request with the same mode. After HTTP 202, read task status or SSE for the final outcome. A normal completion can win the race. An older retained cancellation intent without a mode is treated as graceful.

`SpooltailProcessProfile` supervises one trusted POSIX child. Give it an absolute executable path and fixed arguments. The task payload is provided on standard input as JSON with `task_id` and `attempt_id`. The child returns one JSON object on standard output. Arrange deployment containment for worker crashes and use a workload with no independent descendants. A replacement worker that cannot confirm a previous child stopped reports a failed outcome with a stop-unconfirmed message. Cell uses its existing cooperative cleanup and supports graceful cancellation.

```python
from relayna.spooltail import SpooltailProcessProfile, SpooltailTaskConsumer

worker = SpooltailTaskConsumer(
    client=client,
    profile=SpooltailProcessProfile("/opt/service/bin/translate-task", timeout_seconds=60),
    task_topic="translation.tasks",
    status_topic="translation.status",
    cancel_topic="translation.cancel",
    cancel_grace_seconds=5,
)
```

### Interactive tasks

For service discovery, authorized HTTP commands and workers that release a
lease while waiting for a reply, see [Interactive tasks](interactive-tasks.md).

### Send live feedback

Install `relayna[spooltail]` and run a broker that supports `send_control`, such as Spooltail 0.0.7. Add a distinct `feedback_topic` to your worker and to `create_spooltail_status_router`. Configure the router with the broker's `spooltail_ws_url` and an async `authorize_feedback(websocket, task_id)` callback. The callback must authenticate the caller and verify access to the configured service and task in the caller's tenant. Enable the gateway only for services whose workers handle feedback.

The configured router advertises `spooltail.feedback.v1` and exposes `/tasks/{task_id}/feedback/ws`. The gateway permits subscriptions to that task's status and control messages for its configured work, status, and feedback topics. Browser writes require a matching Origin and Host at the gateway. The gateway then connects to the configured broker as a service. Keep the broker listener private. Existing `/events` SSE clients can continue to read progress. Cell and the single-exchange process profile do not accept live feedback. A local async handler or supervisor can apply changes on its own execution channel.

Use one `SpooltailFeedbackSession` to interleave progress and feedback. Run the watcher concurrently with calls to `send_feedback`. Use the service's WebSocket URL and configured topics. Pass caller credentials in `headers` for native clients.

```python
import asyncio
from contextlib import aclosing

from relayna.spooltail import SpooltailFeedbackSession


async def update_translation(token: str, task_id: str, feedback_id: str) -> None:
    async with SpooltailFeedbackSession(
        f"wss://translation.example/tasks/{task_id}/feedback/ws",
        task_topic="translation.tasks",
        status_topic="translation.status",
        feedback_topic="translation.feedback",
        headers={"Authorization": f"Bearer {token}"},
    ) as session, aclosing(session.watch(task_id)) as progress:
        async def show_progress() -> None:
            async for frame in progress:
                print(frame)

        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(show_progress())
            receipt = await session.send_feedback(task_id, {"glossary": {"book": "livre"}}, feedback_id=feedback_id)
            print(receipt.feedback_id, receipt.offset, receipt.partition)
```

The session sends a JSON `send_control` command with `task_topic`, `status_topic`, `control_topic`, `task_id`, `feedback_id`, and object `payload`. The UTF-8 command limit is 8 KiB. `control_accepted` carries the durable journal offset and may carry a partition. The session matches receipts and errors by control topic, task ID, and feedback ID. It reconnects progress using the last delivered status event ID independently of the control receipts. An initial `after` can come from the application's saved progress cursor. If the saved event is terminal, use that final state. On a `gap` frame, read retained status or ask the application to resync.

Use a stable application-generated ID for each logical update. The session retries temporary failures with the same ID and payload within its retry budget. If it raises `SpooltailFeedbackUncertain`, reuse the exception's `feedback_id` and the original payload. Broker errors expose HTTP-style status codes, including 400 for invalid commands, 403 for denied operations, 404 for unknown tasks, and 409 for conflicting IDs or new feedback after the broker closes admission. With unsealed completion, an accepted update can race finalization. If terminal status arrives without an outcome for that ID after replaying retained history, treat the update as unconfirmed by the worker.

#### Apply feedback at a worker checkpoint

`context.feedback(after=...)` reads retained and then live updates in broker order for the active attempt. The worker stops its iterator when the attempt ends or loses its lease. A missing retained cursor raises the native client's `CursorGapError`. Recover application state explicitly before deciding whether to start again from the oldest retained input.

Use `await context.feedback_history(after=cursor)` to read one retained page during the active attempt. It returns a list of up to 64 `SpooltailFeedback` values in broker order, with the same exclusive cursor and `CursorGapError` behavior. Use the final value's `feedback_id` for the next page or for `context.feedback(after=...)` to receive updates appended since that page. An empty list marks the current end of retained history.

For finalization that includes an external write, use Spooltail 0.0.7 or later for both the broker and native Python client. After resolving retained updates, call `await context.seal_feedback(after=last_resolved_id)` before writing the artifact. Use `None` when no feedback has been resolved. Catch `relayna_spooltail.FeedbackPendingError` inside the handler, resolve the newer feedback, and retry the seal under the same lease. A successful seal closes admission to new feedback and returns a durable finalization ID. Use that ID to deduplicate external writes across attempts. The worker attaches it to successful terminal completion.

A translation supervisor can read ahead by one item while translating the current page and apply each ready update before dispatching the next page. In the following example, `state.apply_once` durably records the glossary change and ID, invalidates only pages affected by the changed terms, and returns the same disposition and revision if the attempt is repeated. `state.translate_missing_page` can reuse a compatible page from an earlier attempt. Those methods are service-owned.

```python
import asyncio
from contextlib import aclosing


async def translate(task, context):
    state = await translation_store.load(task.task_id)
    async with aclosing(context.feedback(after=state.last_reported_feedback_id)) as updates:
        pending = asyncio.create_task(anext(updates))
        try:
            while True:
                while pending.done():
                    update = pending.result()
                    pending = asyncio.create_task(anext(updates))
                    outcome = await state.apply_once(update.feedback_id, update.payload)
                    await context.publish_feedback_outcome(
                        update.feedback_id, outcome.disposition, revision=outcome.revision, reason=outcome.reason
                    )
                    await state.record_reported(update.feedback_id)
                page = await state.next_missing_page(task.payload["pages"])
                if page is None:
                    break
                await state.translate_missing_page(page)
        finally:
            pending.cancel()
            await asyncio.gather(pending, return_exceptions=True)
    await context.publish_status(status="completed", result=await state.collect_result())
```

Feedback outcomes are nonterminal `feedback` events with `meta.spooltail_feedback` containing the ID, an `applied` or `rejected` disposition, and optional revision and reason. Use caller-safe reason codes. The status history retains outcomes independently of broker receipts. A crash between an effect, publication, and checkpointing can repeat an outcome, so deduplicate on the same feedback ID.

#### Await a child task while accepting feedback

Call `wait_for_spooltail_task(client, status_topic, child_id, after=cursor)` with a native Spooltail client. The helper returns a `StatusEventEnvelope` for `completed`, `failed`, or `cancelled`. It handles retained terminal statuses and defaults to two reconnect attempts from the last status event ID it received. Pass a saved event ID to resume after it, or omit `after` to start from retained status. An unavailable cursor raises the native client's `CursorGapError`. Reconcile the result or choose a new checkpoint in the parent. Use `asyncio.timeout()` for an overall wait limit.

In this example, a parent selects one translation child. The application supplies `submit_child` and `apply_feedback`. They submit work with a stable task ID and return a new child ID when an accepted revision changes the page. Cancelling and awaiting the superseded wait closes its subscription. The old broker task has its own lifecycle.

```python
import asyncio
from contextlib import aclosing

from relayna.spooltail import wait_for_spooltail_task


async def translate_page_with_feedback(task, context, client, status_topic):
    child_id = await submit_child(task)
    async with aclosing(context.feedback()) as updates:
        pending_update = asyncio.create_task(anext(updates))
        pending_child = asyncio.create_task(wait_for_spooltail_task(client, status_topic, child_id))
        try:
            while True:
                ready, _ = await asyncio.wait((pending_update, pending_child), return_when=asyncio.FIRST_COMPLETED)
                if pending_update in ready:
                    update = pending_update.result()
                    replacement = await apply_feedback(task, update)
                    pending_update = asyncio.create_task(anext(updates))
                    if replacement is not None and replacement != child_id:
                        pending_child.cancel()
                        await asyncio.gather(pending_child, return_exceptions=True)
                        child_id = replacement
                        pending_child = asyncio.create_task(wait_for_spooltail_task(client, status_topic, child_id))
                        continue
                if pending_child in ready:
                    terminal = pending_child.result()
                    break
        finally:
            pending_update.cancel()
            pending_child.cancel()
            await asyncio.gather(pending_update, pending_child, return_exceptions=True)

    if terminal.status.lower() == "completed":
        await context.publish_status(status="completed", result=terminal.result)
    else:
        await context.publish_status(status="failed", message=f"Child {child_id} {terminal.status}")
```

Keep one wait per selected child to aggregate several pages concurrently. If applying feedback requires an external final write, resolve and seal feedback before committing it as described above.

### Run the steering example

`examples/spooltail_steering.py` generates a JSON report. A client watches the task progress and changes the title while the worker holds the lease. The worker resolves retained updates, seals feedback at the last resolved ID, and writes the report using the finalization ID as its idempotency key. The commands below use the Spooltail 0.0.8 broker and its published native Python wheel.

Build and start the broker in one terminal. Use a new checkout directory for `SPOOLTAIL_SRC`.

```bash
export SPOOLTAIL_SRC="$HOME/spooltail-0.0.8"
git clone --branch v0.0.8 https://github.com/Relayna/relayna-spooltail.git "$SPOOLTAIL_SRC"
cargo build --release --locked --manifest-path "$SPOOLTAIL_SRC/Cargo.toml"

SPOOLTAIL_DATA="$SPOOLTAIL_SRC/steering-data" \
  SPOOLTAIL_LISTEN=127.0.0.1:7474 \
  SPOOLTAIL_GRPC_LISTEN=127.0.0.1:7443 \
  SPOOLTAIL_GRPC_TLS=off \
  "$SPOOLTAIL_SRC/target/release/spooltail"
```

In another terminal, work from a Relayna SDK checkout whose installer pins Spooltail 0.0.8. Use `--no-sync` after installing the native wheel so `uv` leaves it in the environment.

```bash
export RELAYNA_REPORT_DIR="$(mktemp -d)"
uv sync --extra spooltail
uv run --no-sync relayna-install-spooltail
uv run --no-sync python examples/spooltail_steering.py
```

The script prints three separate results.

1. A broker receipt for `title-1` with its journal offset.
2. A worker outcome with `feedback_id` set to `title-1` and `disposition` set to `applied`.
3. The completed result with title `Weekly metrics`, count `3`, total `21`, and the path to the JSON report.

The script uses dedicated topics per run and a process-local event to time the example update. In a deployed service, configure stable topic names, authorize callers through the service WebSocket, and apply feedback at your workload's own checkpoints. Use durable application state for inputs that cannot be reconstructed from broker history. If replacement workers can run on different hosts, use shared artifact storage with a conditional create keyed by the finalization ID.

### Run the reference service

With the broker running, use an SDK checkout whose `.venv` contains the native
client. Start the reference service using `--no-sync` to keep that client
installed. The default handler echoes the JSON payload.

```bash
uv run --no-sync --with uvicorn uvicorn --app-dir examples \
  spooltail_service:app --host 127.0.0.1 --port 8000
```

In a second terminal, submit a new task and watch server-sent events
until completion. HTTP 202 means the broker accepted the task. The latest
status can return 404 before the worker publishes its first event. These
commands give the stream 15 seconds to finish before reading the result.

```bash
base=http://127.0.0.1:8000
task_id=$(python -c 'from uuid import uuid4; print(uuid4().hex)')
curl -fsS --max-time 10 -H 'Content-Type: application/json' \
  --data "{\"task_id\":\"$task_id\",\"payload\":{\"number\":21}}" \
  "$base/tasks" &&
curl -fsSN --max-time 15 "$base/events/$task_id" &&
curl -fsS --max-time 10 "$base/status/$task_id" &&
curl -fsS --max-time 10 "$base/history/$task_id"
```

Register the same service URL in Gateway and Studio according to their existing policies. For Studio on the same machine, allow the specific loopback target with `RELAYNA_STUDIO_CAPABILITY_REFRESH_ALLOWED_NETWORKS=127.0.0.1/32`. Refresh the registered service's capabilities, then open `/tasks/<service-id>/<task-id>` in Studio with the ID returned by the submission. The task detail displays up to 200 retained broker events in order and the latest result. Use **Reload Timeline** to refresh from the service.

Configure `RELAYNA_STUDIO_DATABASE_URL` to retain observed task events in the existing PostgreSQL Studio event store. Studio projects events during a task-detail read and deduplicates them by service, task, and source event. To include Gateway usage, configure `RELAYNA_STUDIO_GATEWAY_URL`, a server-side operator token with `usage:read` in `RELAYNA_STUDIO_GATEWAY_USAGE_TOKEN`, and `RELAYNA_STUDIO_GATEWAY_SERVICE_MAP` as a JSON object mapping Studio service IDs to Gateway registrations. Include both the SDK and the Gateway hosts in `RELAYNA_STUDIO_CAPABILITY_REFRESH_ALLOWED_HOSTS`. Usage totals reflect retained observations, and the task detail labels broker counters as broker-wide.

### Run the reference handler in Cell

On a host with Cell's OCI runtime and its operator socket available, build the Cell project's `cell-task` launcher and its fixed-policy reference OCI image. Supply the trusted binary, image, socket, and workload timeout through deployment settings when starting the same reference service. [Cell launcher and image setup](https://github.com/Relayna/relayna-cell/blob/c36918cd2e710a30baea674266cc9b796a8426cd/examples/relayna-sdk-task/README.md)

```bash
RELAYNA_CELL_TASK_LAUNCHER=/absolute/path/to/cell-task \
RELAYNA_CELL_IMAGE=relayna-cell/sdk-task:local \
RELAYNA_CELL_SOCKET=/run/relayna-cell/api.sock \
RELAYNA_CELL_TIMEOUT=60 \
  uv run --no-sync --with uvicorn uvicorn --app-dir examples \
  spooltail_service:app --host 127.0.0.1 --port 8000
```

The worker sends `task_id`, `attempt_id`, and the JSON payload to the launcher. The launcher runs the configured image, cleans up the Cell, and reports the JSON result and the Cell ID. The worker publishes the result and records `meta.cell.cell_id` and `meta.cell.execution_id` when available. The launcher receives an empty inherited environment. Client submissions select the payload only.

A trusted launcher wrapper can select a named Cell profile with `--profiles` and
`--profile`, and pass through the image, timeout, socket and inference flags that
the SDK already supplies. The launcher rejects flags that disagree with the
profile. When Cell exports task artifacts, the SDK records the profile and
relative manifest reference in `meta.cell.profile` and
`meta.cell.artifact_manifest`. The manifest and artifact bytes remain on the
launcher host under its configured private artifact directory.

Reusable SDK users can pass `profile=SpooltailLocalProfile(handler)` or `profile=SpooltailCellProfile(launcher, image, ...)` to `SpooltailTaskConsumer`. For scoped inference, use the compatible Cell launcher and daemon with server-owned inference configuration and set `RELAYNA_CELL_INFERENCE=1` for the reference service or `inference=True` on the Cell profile. The SDK passes the fixed flag to the launcher and attaches up to 64 validated observations in Cell journal order to `meta.cell.inference`. `truncated: true` means Cell recorded more matching events. Studio correlates them with Gateway request observations using the task and attempt IDs.

## Capability differences

| Capability | Spooltail behavior |
| --- | --- |
| Work and status storage | One Spooltail broker owns leased work and status history. RabbitMQ and Redis services are unnecessary. Broker records, including results, fit within a 1 MiB journal frame. Retention is broker-managed, with no Relayna per-task Redis TTL or history length setting. |
| Acknowledgement and results | A successful handler return acknowledges its lease and writes `completed` atomically. A handler can supply one terminal `completed` or `failed` event and a result through its context. Relayna commits that event after the handler returns. Progress events publish immediately. Have workers publish terminal status through their context so it is coupled to acknowledgement. |
| Retry and lease recovery | Handler exceptions use native delayed retry when a retry budget is configured. Exhaustion writes `failed` atomically, and invalid work is marked dead in the group. The worker renews its lease while the handler runs. Lease expiry can redeliver work even without an explicit retry policy. The broker exposes a generation counter, so Relayna counts one retry per explicit requeue or per two expired claims. External handler side effects need their own idempotency. |
| Existing SDK features | The Spooltail adapter covers individual task submission, status, result, history, SSE, and the Studio registered-service task detail. Opt-in operator retry and replay use retained SDK failures. Batch publishing, priority, routing and sharding, workflows, aggregation, and Redis repositories are outside this adapter's scope. Native dead-letter settlement still quarantines invalid work for its group. |
| Broker maturity | The verified broker is a single-node preview. It lacks replication, failover, and physical storage reclamation. |

For local integration tests, run the broker on loopback with plaintext gRPC. From the Relayna root, run the following command with an authenticated GitHub CLI. It invokes the same installer and tests the SDK in an isolated Relayna environment.

```bash
SPOOLTAIL_TEST_TARGET=127.0.0.1:7443 make test-spooltail
```

Set `SPOOLTAIL_TEST_CANCEL=1` as well when running against a cancellation-capable broker.

To exercise the extended modes and feedback, run the 0.0.8 broker and set its two endpoints and binary path.

```bash
SPOOLTAIL_TEST_TARGET=127.0.0.1:7443 \
  SPOOLTAIL_TEST_WS_URL=ws://127.0.0.1:7474/ws \
  SPOOLTAIL_TEST_BROKER_BINARY=/path/to/relayna-spooltail/target/release/spooltail \
  uv run --isolated --locked --extra dev --with uvicorn sh -ec \
  'relayna-install-spooltail; python -m pytest tests/test_spooltail_live_cancellation.py tests/test_spooltail_live_feedback.py'
```

The broker binary path enables the test that starts and restarts its own broker against a temporary journal.

To test the opt-in blocking worker, start the 0.0.8 broker and enable the live blocking-claim test. The test target installs the matching wheel.

```bash
SPOOLTAIL_TEST_TARGET=127.0.0.1:7443 SPOOLTAIL_TEST_BLOCKING_CLAIMS=1 make test-spooltail
```

## Retry a failed task or replay a dead letter

Enable recovery on a private SDK operator service with `recovery_enabled=True` or set
`RELAYNA_SPOOLTAIL_RECOVERY=on` for the reference service. Install the native
Spooltail wheel with `relayna-install-spooltail` to use topic replay and
enumerate retained failures.

Studio's **Failed Tasks** page can read the retained failure, submit a retry,
and open the resulting task. SDK services advertise the existing failed-task
and dead-letter route IDs when recovery is enabled. Keep the SDK operator
routes private and use Studio's operator authorization for mutations.

The failed status is the durable dead-letter record. The broker settles the
original work and records its terminal failure atomically. The SDK uses the
original retained work record to replay it. One recovery can be accepted per
failed task. Equivalent retries share one recovery task ID, and conflicting
inputs return 409. The original remains failed and its history can still be
read. The replacement runs on the same topic with a fresh task ID and the
original correlation ID. If it fails, it has its own recovery action. An
operator can supply a JSON-object payload override using the retry endpoint.

Call `GET /failed-tasks` or `GET /dlq/messages` for bounded pages of retained
failures. Keep following `next_cursor` on empty pages until it is absent.
An expired journal cursor returns 410. A task ID filter reads the latest status
directly. Replay requires the original work record and terminal failure to
remain available. Invalid native work records that cannot become valid SDK
tasks are quarantined by the broker and are outside the SDK recovery routes.

## RabbitMQ and Redis

Use `RelaynaRabbitClient` to publish and `TaskConsumer(rabbitmq=..., handler=...)` to consume. Configure `SharedTasksSharedStatusTopology` with the RabbitMQ URL and task and status exchanges and queues. Set the Redis URL when constructing the FastAPI runtime with `create_relayna_lifespan(topology=..., redis_url=...)`. See the [complete RabbitMQ and Redis example](getting-started.md).
