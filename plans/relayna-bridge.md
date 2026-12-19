# Implement Relayna Bridge in the Python SDK

An agent submits a slow report request, gets a task ID immediately after
durable admission and disconnects. Another authorized client resumes the
event stream from the last event ID and retrieves the report. The report
server still handles one ordinary blocking HTTP request. Repeat the demo
against an existing MCP tool, with the same client code and unchanged
upstreams. Run both demos on Spooltail and RabbitMQ with Redis.

Maintain this plan under [PLANS.md](../PLANS.md). Both adapters are a
[source preview](../docs/bridge.md). The first release covers explicitly read-only HTTP
operations and MCP tools. The preview also supports resumable read-only
jobs and explicitly authorized writes. Optional streaming, configuration
and agent integrations have separate acceptance tests.

## Progress

- [x] 2026-12-19 — Compared the checkout with the latest remote SDK tag,
  traced admission through settlement and checked existing tests.
- [x] 2026-12-19 — Captured the released report contract on both backends
  and verified the reconnect demo with an ordinary handler in step 1.
- [x] 2026-12-19 — Implemented the HTTP adapter and ran the reconnect
  demo against both backends in step 2.
- [x] 2026-12-19 — Added the optional MCP client in step 3 and tested
  both current and older Streamable HTTP servers.
- [x] 2026-12-19 — Verified source and wheel recovery in step 4 and
  required the same live Bridge tests in CI.
- [x] 2026-12-19 — Implemented durable job recovery and verified worker
  replacement after upstream acceptance in step 5.
- [x] 2026-12-19 — Required explicit authorization for external writes,
  tested approvals and recovered interrupted dispatches in step 6.
- [x] 2026-12-19 — Tested upstream SSE, an opt-in status WebSocket,
  YAML and OpenAPI imports, MCP Tasks and portable consumers in step 7.

## Surprises & Discoveries

- The README describes a source build, but `sdk-v1.18.0` at `8302593`
  already includes [RelaynaService](../src/relayna/service.py). The
  checkout at `785fbf5` has identical SDK source and package metadata.
- [The MCP dispatcher](../src/relayna/mcp/server.py) invokes local Python
  callables. Calling an external MCP server needs a client.
- The Python MCP 2.4 client can repeat a call on a header mismatch. Use
  the negotiated session's single call after checking the listing so a
  refreshed schema cannot bypass validation on a resend.
- A separate HTTP read timer could interrupt MCP session cleanup just
  after the worker deadline expired. Delaying DELETE exposed this race
  against the step 3 wheel. Use one attempt deadline and give DELETE
  its own socket timeouts.
- [The worker](../src/relayna/spooltail/worker.py) renews leases, buffers
  terminal events until return and defaults a normal return to success.
  A lost lease can cause redelivery even with zero configured retries.
- [The default Spooltail pair](../docs/portable-services.md) supports ordinary
  work but lacks deferred settlement. Spooltail 0.1.0 already supplies both
  `DEFER` and `Lease.deferrals`. Ping does not report broker capabilities.
  A newer client can connect to an older broker that rejects deferral.
- The two brokers handle cancellation differently after sealing feedback.
  Sealing protects the approval decision. It cannot by itself guarantee
  that a cancellation acknowledged by the API wins against dispatch.
- A worker can disappear after persisting a stream delta but before
  publishing it. Store the last delta length and check the most recent
  public sequence before sending the upstream cursor.
- Gateway and Studio already consume the portable service contract.
  Studio's current discovery parser accepted both backend profiles.

## Decision Log

- Deliver one pull request per step, based on the previous branch. Verify
  each step before starting the next. Require more than 95% line coverage
  for each phase's new code and retain the SDK's 98.01% overall minimum.
- Build `relayna.bridge` as an additive package. Each named service binds
  one operator-selected operation. The agent supplies validated arguments
  only. Keep broker selection, remote addresses, tool names and credentials
  under deployment control.
- Keep the installed wheel tests isolated with `python -I`, including
  the child worker. Fail CI on missing broker endpoints and enforce
  Bridge coverage separately from the SDK total.
- Keep [portable API v1](../docs/portable-api.md) as the agent interface.
  SSE covers progress and reconnect on either backend. Spooltail's native
  feedback WebSocket remains separate. Calling an MCP server and serving
  MCP to agents are distinct features.
- Ship Python configuration first. Keep one-shot reads independent of a
  checkpoint store. Jobs use a separate namespace and the broker's timer.
  A worker processes one lease at a time. Limit parallel calls by bounding
  worker replicas per service and document that this is no global rate limit.
- Require an explicit upstream idempotency guarantee or a reconciliation
  callback. Store intent before dispatch. On Spooltail, first save a ready
  record and require a counted deferral before calling the upstream.
  Leave the default client unchanged for existing deployments.
- Keep write access in a separate `EffectBridge`. Only a worker policy
  returning `True` can authorize a dispatch. When review is required,
  bind each decision to the current question, exact input and operation
  version. Give the authenticated cancellation route and worker competing
  conditional updates to the same checkpoint. Default to no repeated
  writes. Reuse the saved key only with explicit upstream deduplication.
- Choose GET with SSE for the upstream streaming option. Resume only
  with explicit opt-in, a saved cursor and consecutive numbered deltas.
  Reserve the separate WebSocket route for authorized status replay.
- Pin one HTTPS operation in code for each import. Keep the YAML loader
  and agent-facing MCP server behind optional imports. Target the
  2026-07-28 Tasks extension for standard read-only text tools with
  cancellation and a durable ownership check on every lookup.

## Caller experience

An application supplies the descriptor and mapping rules once. For example,
a report endpoint accepts a JSON object with a required string `month` and
returns a JSON object with a string `summary`.

```python
from relayna.bridge import HTTPBridge

bridge = HTTPBridge(
    name="monthly-report",
    descriptor={
        "version": "1.0",
        "title": "Monthly report",
        "input_schema": {
            "type": "object",
            "properties": {"month": {"type": "string"}},
            "required": ["month"],
        },
        "actions": [],
    },
    method="POST",
    url="https://reports.internal/monthly",
    side_effects="read_only",
    timeout_seconds=600,
    result_field="summary",
)

async def worker():
    async with bridge.service, bridge:
        await bridge.service.run_forever(bridge.handle)
```

Expose the ordinary `bridge.service.router()` under application authentication
and per-task authorization. An API-only process opens just the service.
Only the worker opens the bridge's upstream client and obtains credentials.
Use `RELAYNA_BACKEND` or an explicit backend as today. An `MCPBridge`
takes the same service settings plus a fixed server and tool. Its default
text mapping accepts a single text result.

For the demo, send `{"task_id":"report-1","payload":{"month":"2026-11"}}`
to `POST /tasks`. Expect HTTP 202 with `{"task_id":"report-1"}` before the
test server releases its response. Read `GET /events/report-1`, disconnect
after a running event, then reconnect with `Last-Event-ID`. Compare the
terminal event with `GET /status/report-1` and `GET /history/report-1`.
Expect `completed` and `result.text` equal to the selected summary.
Reconnecting alone must never invoke the upstream again.

## Compatibility and execution rules

The existing Python producer or FastAPI router writes a normal
[task envelope](../src/relayna/contracts/task.py). The portable worker
passes it to the adapter as a normal handler. The handler publishes through
`ServiceContext` and leaves lease renewal, retry, acknowledgement and
terminal commit to the worker. Preserve [RabbitMQ dispatch and the Redis
journal](../src/relayna/_rabbit.py) and [Spooltail claims, completion and
history](../src/relayna/_spooltail.py) as separate implementations.

Keep the released imports, schemas, profile flags, routes, queue names,
topic conventions, event IDs, cursor behavior and stored records readable.
Use new service names so older workers never claim Bridge traffic. They
can decode the envelope but lack the operation mapping. Never repurpose
an existing service name for a different upstream while tasks are retained.

| Condition | Handler behavior |
| --- | --- |
| Waiting for a synchronous response | Publish `running` with optional `meta.bridge.phase`. Report only observed phases. SSE keepalives carry no percentage. |
| Valid final output | Publish one `completed` with bounded `result.text`, then return. |
| Invalid input, permanent rejection or bad response | Publish `failed` with a stable safe error code. Never return silently or expose raw exceptions. |
| Temporary failure of a repeatable operation | Use the service retry budget, zero by default. Raise a sanitized handler error for eligible retries. On exhaustion publish a safe failure. Disable nested client retries. |
| Cancellation or lost lease | Close outstanding I/O and propagate interruption. Let the worker settle. Stopping local work does not confirm remote cancellation. |
| Worker exits before settlement | Allow redelivery of reads. Expect possible repeated calls and a single committed terminal outcome. |

## Implementation steps

Run commands from the repository root using Python 3.13+ and uv. Begin
with `make sync` and `uv run --extra dev pytest tests/test_contracts.py`.
New paths and test commands below belong to their respective steps.
Recheck the newest `sdk-v*` tag before each release.

### 1. Capture the behavior before building adapters

Add a loopback HTTP server with a response gate and request counter under
`tests/bridge/`. Exercise the demo with a plain portable handler as the
control. Record sanitized discovery, submission, status, history and SSE
fixtures using the tagged SDK. Verify both reader directions, including an
old reader ignoring optional Bridge metadata. Cover same-ID retries,
changed-payload conflicts, pre-event 404, invalid payloads, cursor gaps
and authorization. Start step 2 with the failing adapter variant.

Run `uv run --extra dev pytest tests/bridge/test_contract.py tests/test_portable.py`.
The control and compatibility cases must pass. Keep the missing-adapter
test with step 2 so the first merged change stays green.

### 2. Wrap one slow HTTP operation

Create `src/relayna/bridge/{__init__,_base,_http}.py`. Compose a standard
`RelaynaService` and an async handler. Require explicit read-only opt-in,
reject unsupported modes and validate configuration before opening sockets.
Pass optional `retry_policy` and `cancellation` through to the service.
Reuse HTTPX from the base package. Map declared scalar fields to GET query
parameters or a POST JSON body. Revalidate at delivery and exclude lineage.
Support plain text and explicit JSON field extraction. Reject unexpected
content, oversized decoded responses and incomplete results.

Use a worker-scoped client with bounded connections, connect and total
deadlines, TLS verification and redirects disabled. Resolve secret headers
from worker configuration. Disallow caller-controlled destinations,
headers and credentials. Keep URLs, tokens and raw bodies out of public
metadata, diagnostics and telemetry. Test with sentinel secrets.

Add `examples/bridge_http.py` and `docs/bridge.md` with the reconnect
demo, retry policy and local cancellation semantics. Link the guide in
`mkdocs.yml` and `README.md`. Run
`uv run --extra dev pytest tests/bridge/test_contract.py tests/bridge/test_http.py`.
Verify the demo, a response slower than a lease, bounded retry on a
temporary failure, zero retries on permanent rejection, timeouts,
redaction, cleanup and no outbound call for invalid input.

### 3. Call an existing MCP tool

Add `bridge/_mcp.py` and a lazy `bridge-mcp` extra in `pyproject.toml`
and `uv.lock`. Select and test a compatible [official Python MCP
client](https://github.com/modelcontextprotocol/python-sdk) with Streamable
HTTP. Keep base and worker-only imports usable without the extra.
Initialize the session, find the configured tool, validate its input
against the declared flat schema and reject incompatible drift before
invocation. Require explicit mapping for richer schemas or results.
Treat tool-reported errors separately from protocol and connection
failures. Bound output, close sessions and never expose all discovered tools.

Add `examples/bridge_mcp.py` and extend the guide. Run
`uv run --extra dev --extra bridge-mcp pytest tests/bridge/test_mcp.py`
with a local test MCP server. Check identical client behavior, a missing
tool, schema drift, tool errors, unsupported content, session loss and
cleanup. Test a clean base wheel separately for a useful missing-extra error.

### 4. Verify the first release on both backends

Follow [the live setup](../docs/development.md#verify-portable-services)
with disposable endpoints and unique service names. Sync dev, Spooltail
and MCP extras together before installing the matching native client.
Extend `.github/workflows/ci.yml` to exercise both source and installed
wheel with a real loopback upstream. Run these checks with all four
`RELAYNA_TEST_*` variables from that guide set.

```bash
uv sync --locked --extra dev --extra spooltail --extra bridge-mcp
.venv/bin/relayna-install-spooltail --version 0.1.0
export RELAYNA_TEST_REQUIRE_LIVE=1
.venv/bin/python -m pytest -rs tests/bridge tests/test_portable.py tests/test_rabbit_portable_live.py
UV_NO_SYNC=1 make format-check lint typecheck test
UV_NO_SYNC=1 make coverage
.venv/bin/coverage report --include='src/relayna/bridge/*' --no-skip-covered --fail-under=95.01
uv build
uv run --extra dev mkdocs build --strict
```

Require both adapters to pass the demo on each backend. Kill a worker
after the remote response but before terminal commit, restart another
worker and verify read redelivery, one terminal outcome and replay by
event ID. Test cancellation before dispatch and during I/O, stale leases,
duplicate submissions, service isolation and bounded parallelism. Report
skipped cases explicitly. A skipped backend does not count as verified.
Require the repository coverage threshold, passing wheel smoke tests,
updated `CHANGELOG.md` and runnable documentation.

### 5. Recover external jobs across worker restarts

Add `bridge/_jobs.py` and `bridge/_checkpoints.py`. Require a shared,
durable checkpoint store with atomic conditional updates. Provide a
Redis reference implementation in a separate namespace with a versioned
record keyed by deployment, service and task ID. Keep private job IDs
out of public status. Store the input fingerprint, operation version,
stable upstream request key, state, job handle, next poll time, absolute
deadline and revision. Reject mismatched records and stale writes.

Persist intent before submitting. Require upstream deduplication or a
reliable reconciliation lookup to recover a lost submission response.
If the outcome cannot be established, stop and flag it for review.
Persist the handle before deferring. On redelivery poll that handle,
respect the remaining deadline, save progress and call `context.defer`
before returning. Persist the bounded final result before terminal commit
so replay can finish without another submission. Cap polling separately
from retries. Reject unsupported deferral configurations before starting
jobs. Test RabbitMQ with Redis and a compatible Spooltail pair, including
a negative test for the pinned pair.

Run `.venv/bin/python -m pytest -rs tests/bridge/test_jobs.py tests/test_portable.py`
with the step 4 environment and a disposable checkpoint store. Interrupt
each transition, including remote acceptance before saving the handle.
Verify one upstream job, recovery by another worker, no busy waiting,
bounded expiry and no retry-budget charge for voluntary deferral.
Document store setup and recovery in the guide.

### 6. Enable external effects and approvals

Build on step 5's store in `bridge/_effects.py`. Declare `external` in
discovery. Require explicit authorization. For approval-gated operations,
use the existing interactive mode, persist the decision against the exact
input and seal feedback before dispatch. Atomically reserve the operation
before sending it. Reuse the same upstream key across safe retries.
If a non-idempotent call may have executed, block further
dispatch and report `failed` with `meta.bridge.code=outcome_unknown`.
Document operator reconciliation before any new submission. Approval
alone does not make a call repeatable.

Run `.venv/bin/python -m pytest -rs tests/bridge/test_effects.py` on both
backends. Prove denial sends nothing, repeated approval cannot duplicate
a write, and a crash or timeout after remote acceptance never triggers
a blind retry. Include cancellation races and store outages.

### 7. Extend only the interfaces that need it

Each row is independent. Add a matching guide section and run
`uv run --extra dev --extra bridge-mcp pytest tests/bridge` with the
indicated fixture plus the live checks from step 4 when delivery changes.

| Extension | Acceptance test |
| --- | --- |
| Upstream SSE or WebSocket adapter | A local stream disconnects mid-result. Resume only from a supported upstream cursor, bound event volume and distinguish partial output from completion. |
| Agent-facing WebSocket | Specify authentication, task authorization, cursor replay, gap handling and slow-client limits before adding a route. Verify SSE parity and cross-task isolation. |
| YAML and OpenAPI import | Generate only allowlisted operations. Reject unsafe destinations, inline secrets and incompatible schemas. Compare discovery with the equivalent Python definition. |
| Agent-facing [MCP Tasks](https://tasks.extensions.modelcontextprotocol.io/) | Test protocol negotiation, task lookup, cancellation and clients without the extension against a pinned protocol version. |
| Gateway and Studio | Verify existing discovery, authorized task lookup and event replay against fixtures. Track any changes in those repositories separately. |

## Rollout and recovery

Start with a new read-only canary service. Track upstream calls per task,
timeouts, retries, queue age and terminal outcomes without logging payloads.
Pause admission on unexpected calls, leaked data or inconsistent results.
Drain workers, preserve history and route new work back to the previous
service. The first release requires no changes to existing stored data.

Before steps 5–6, test backup and restoration of the checkpoint namespace
in isolation. Retain records through the full retry, redelivery and
reconciliation window. Drain or keep a compatible worker for each record
version. If checkpoints are missing or stale, stop writes, restore the
matching backup and reconcile against the upstream before resuming.
Never replay an uncertain write from an empty store.

## Outcomes & Retrospective

Step 1 captured [the shared fixture](../tests/bridge/sdk-v1.18.0.json)
from the tagged source on disposable RabbitMQ with Redis and Spooltail
0.0.8. The test compares the actual SSE events with latest status and
history before removing per-run IDs, time and service name. Both backends
returned the same data after reconnect with one upstream request. All
three Bridge tests passed on Python 3.14 source and the installed Python
3.13 wheel. No adapter code ships in this phase.

To repeat the tagged check, configure the live environment from step 4.
Extract `git archive sdk-v1.18.0 src` into an empty temporary directory
and run `PYTHONPATH="$directory/src" .venv/bin/python -m pytest -q tests/bridge/test_contract.py`
with `directory` set to that location. Run this against the step 1 test
revision. Expect three passes without skips.

Step 2 runs the same [contract test](../tests/bridge/test_contract.py) with
`HTTPBridge`. All 58 Bridge tests passed against the installed Python 3.13
wheel and live test services. The [loopback demo](../examples/bridge_http.py)
also passed over HTTP with both backends. Disconnecting the reader led to
one upstream POST per task. Interrupting a worker before terminal commit
led to two calls for that task, as expected for a repeatable read. The
adapter accepts only explicit read-only configuration. Keep the same
restriction when adding MCP tools.

Step 3 adds [the MCP worker](../src/relayna/bridge/_mcp.py). All 94
Bridge tests passed against the Python 3.13 wheel on both backends.
The base wheel mounted the task API without the MCP client. A worker
without the extra reported how to install it. The contract demo used
the official MCP server, while a separate loopback server exercised
the 2025-06-18 handshake, session loss and cleanup. A worker interrupted
after the tool returned had to repeat the read in a fresh session.
The [current limits](../docs/bridge.md#check-tool-compatibility) include
one text block, a flat input schema and a maximum of 16 listing pages.

Step 4 verified all 110 Bridge cases on Python 3.14 source and the wheel
installed on Python 3.13 and 3.14 without Bridge skips. Both demos also
resumed over TCP on each backend. [Recovery tests](../tests/bridge/test_recovery.py)
stopped a child before commit or delayed it until another worker finished.
Both adapters repeated the read and returned one completed event across
history, latest status and replay. The tests also checked cancellation,
service isolation and a two-worker limit. A slow session DELETE now
completes even when the original MCP call is still blocked.

The combined wheel suite skipped one separate portable deferral case
because Spooltail 0.0.8 lacks that capability. Step 5 needs a compatible
client and broker. The read-only checks require no deployment migration.

Step 5 added [JobBridge](../src/relayna/bridge/_jobs.py) and the
[checkpoint store](../src/relayna/bridge/_checkpoints.py). The
[report example](../examples/bridge_jobs.py) lost its worker after the
server accepted the POST but before the response arrived. On both
backends a replacement used the same request key and completed the
original job. The transition tests also verified lookup recovery,
poll limits, progress, expiry and replay after a saved terminal result.
Two Redis clients raced a conditional update and only one succeeded.
The backup test restored a private checkpoint into the disposable test
store before another worker resumed the job.

The [worker guide](../docs/bridge.md#resume-an-external-job) covers store
retention and the upstream guarantees needed for safe recovery. Local
cancellation does not guarantee remote cancellation. Only read-only jobs
are enabled in this step.

Step 6 added [EffectBridge](../src/relayna/bridge/_effects.py), a
[shipment example](../examples/bridge_effects.py) and an
[operator guide](../docs/bridge.md#reconcile-uncertain-writes).
[Tests](../tests/bridge/test_effects.py) interrupted the worker after
decision persistence, after remote acceptance and after result storage
on RabbitMQ with Redis and Spooltail. A missing response stopped a
non-idempotent operation with `outcome_unknown`. An upstream that
deduplicates by key accepted a retry with that same key. Both backends
honored a denial arriving during authorization and a cancellation
winning the checkpoint immediately after feedback closed. The public
task and status envelopes and the existing v1 job records are unchanged.

Step 7 verified [stream recovery](../tests/bridge/test_stream.py) on
both backends. Workers stopped before and after progress publication and
after saving completion. Replacements resumed from the last saved delta
or returned the saved answer without contacting the feed.
[WebSocket tests](../tests/bridge/test_websocket.py) also cover cursor
gaps, slow connections, disconnect cleanup and task isolation.

[Import tests](../tests/bridge/test_config.py) compared discovery against
handwritten HTTP adapters. [MCP Tasks tests](../tests/bridge/test_tasks.py)
negotiated over HTTP, rejected clients without the extension before
admission and exercised lookup and cancellation by owner.
[Consumer fixtures](../tests/bridge/test_consumers.py) cover the Gateway
and Studio requests at the service boundary. No broker, Gateway, Studio
or protocol changes are required by these fixtures. Validate deployment
authentication and proxy routing separately.
