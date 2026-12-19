# Run Relayna Bridge examples

Use Bridge when the operation already exists and an agent needs to
submit it as a task, disconnect and retrieve the result later. The
worker owns the upstream address and credentials. The agent sees the
task ID, public progress and the mapped result.

For a blocking API, start with the [HTTP demo](bridge.md#run-the-report-demo).
It turns one slow POST into a task with replayable status events.
Submit it with curl or [a Python agent](bridge.md#submit-from-a-python-agent).
For incremental text, try the [stream demo](#resume-a-stream) below.
Only an upstream that produces deltas can provide incremental text.

## Prepare the checkout

Use Python 3.13 or 3.14, uv and the SDK 1.19.1 checkout. Run commands
from its root in Bash or Zsh. The earlier quickstart checkouts predate
Bridge. The examples live in the repository. To add the SDK to your own
application, see [wheel installation](releases.md#sdk-1191-and-relayna-bridge).

```bash
make sync
.venv/bin/python -c 'import relayna; print(relayna.__version__)'
```

Expect `1.19.1`. The development environment includes the optional
Python packages used in these demos. Use the virtual environment's
executables below to keep any separately installed Spooltail client.

## Validate a configuration offline

This first command runs without Docker, a broker or upstream credentials.

```bash
.venv/bin/python -I examples/bridge_config.py
```

```text
report.yaml and report.openapi.yaml describe the same POST
Validated input: {"month": "2026-11"}
```

[bridge_config.py](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_config.py)
loads [a short manifest](https://github.com/Relayna/relayna-sdk/blob/main/examples/report.yaml)
and [the equivalent OpenAPI operation](https://github.com/Relayna/relayna-sdk/blob/main/examples/report.openapi.yaml).
It checks that both yield the same service profile and validates a sample
payload locally. The script selects a Spooltail profile without opening
a connection. No request goes to `reports.example`.

To use your own endpoint, choose **one** file, replace the example URL
in the file and the trusted pin in Python, and match the input schema to
the service. Choose your backend, then run the returned `HTTPBridge` in
a worker. The [import rules](bridge.md#import-an-allowlisted-http-read)
describe the supported subset and how to supply credentials separately.

## Choose a backend

[Prepare the checkout](#prepare-the-checkout) first. Use a fresh shell
and disposable Docker containers for the remaining demos.
Start the shared Redis container below and choose **one** broker.
The ports bind only to loopback. Keep these demo stores separate from
application data.

| Example | Python extra in your app | Storage beyond the task backend |
| --- | --- | --- |
| [Blocking HTTP](bridge.md#run-the-report-demo) | Base SDK | None |
| [Call an MCP server](bridge.md#run-the-mcp-demo) | `bridge-mcp` on the worker | None |
| [Poll a job](bridge.md#run-the-job-demo) or [approve a write](bridge.md#try-an-approval) | Base SDK | Durable checkpoints |
| [Resume SSE and WebSocket](#resume-a-stream) | Base SDK for the adapter, a WebSocket-capable server and client for the demo | Durable SSE checkpoints |
| [Load YAML or OpenAPI](#validate-a-configuration-offline) | `bridge-yaml` | None |
| [Serve MCP Tasks](#offer-a-report-as-an-mcp-task) | `bridge-mcp` | Shared task ownership records |

These demos use `RedisCheckpointStore` for checkpoints and ownership.
RabbitMQ also uses Redis for status. On Spooltail, task history stays on
the broker. A simple HTTP or MCP read on Spooltail needs no Redis.

```bash
docker run --rm -d --name bridge-119-redis -p 127.0.0.1:29679:6379 \
  redis:7-alpine redis-server --appendonly yes --maxmemory-policy noeviction
export BRIDGE_REDIS_URL=redis://127.0.0.1:29679/0
docker exec bridge-119-redis redis-cli ping
```

Wait for `PONG`. Keep the same shell for the client commands.

### RabbitMQ and Redis

```bash
docker run --rm -d --name bridge-119-rabbit -p 127.0.0.1:29672:5672 rabbitmq:4-alpine
export RELAYNA_BACKEND=rabbitmq_redis
export RELAYNA_AMQP_URL=amqp://127.0.0.1:29672/
export RELAYNA_REDIS_URL="$BRIDGE_REDIS_URL"
docker exec bridge-119-rabbit rabbitmqctl await_startup
```

If the container is still starting, repeat the last command. Once it
succeeds, [run the stream demo](#resume-a-stream).

### Spooltail

Use the `spooltail` extra in an application and an authenticated GitHub
CLI with access to the Spooltail releases. Install the native client
**after** syncing. This setup uses 0.1.0 for both components so it also
supports deferred polling and approvals. The default 0.0.8 pair works
for ordinary reads. Use a fresh broker for the demo.

```bash
.venv/bin/relayna-install-spooltail --version 0.1.0
docker run --rm -d --name bridge-119-0.1.0 --platform linux/amd64 \
  -e SPOOLTAIL_GRPC_LISTEN=0.0.0.0:7443 -e SPOOLTAIL_GRPC_TLS=off \
  -e SPOOLTAIL_LISTEN=0.0.0.0:7474 \
  -p 127.0.0.1:29543:7443 -p 127.0.0.1:29574:7474 \
  ghcr.io/relayna/relayna-spooltail:0.1.0
export RELAYNA_BACKEND=spooltail
export SPOOLTAIL_TARGET=127.0.0.1:29543
export SPOOLTAIL_WS_URL=ws://127.0.0.1:29574/ws
docker logs bridge-119-0.1.0
```

Wait for both listeners to start. These plaintext endpoints are for
isolated local use. See [portable service configuration](portable-services.md#configure-one-backend)
for TLS and broker upgrade guidance.

## Resume a stream

Run this in the shell where you configured the broker. The script starts
a loopback feed, worker and authorized WebSocket reader, then closes
them when the task finishes.

```bash
.venv/bin/python -I examples/bridge_stream.py
```

```text
Submitted <task-id>
Delta 1: 'Report for'
Reconnecting after delta 1
Delta 2: ' 2026-11'
Completed: Report for 2026-11
```

[bridge_stream.py](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_stream.py)
demonstrates two independent interruptions.

1. **Worker to upstream.** The example feed closes after delta 1.
   `SSEBridge` checkpoints the text and retries with `Last-Event-ID: 1`.
   The feed sends delta 2 and a final `done` event. Enable `resume=True`
   only for [stable, numbered feeds](bridge.md#read-an-upstream-sse-feed).
2. **Agent to Relayna.** The reader saves the first delta's
   `data.event_id`, closes the socket and reconnects to
   `/ws/{task_id}?after=<encoded-event-id>`. The authorization callback
   checks the task and token again. The reader receives the remaining
   events, including the final result. The leading space in delta 2
   belongs to the report.

Keep upstream sequence numbers separate from Relayna event IDs. If a
reader receives a `gap`, fetch authorized task history before resuming.
For a public service, [authorize each connection](bridge.md#subscribe-over-websocket)
and use WSS. To follow a blocking operation the same way, mount the
WebSocket router on its service and expect lifecycle events and a final
result.

## Offer a report as an MCP task

Use this direction when the **agent speaks MCP** and the existing system
accepts ordinary HTTP. Start the slow report endpoint in a second terminal
at the same repository root.

```bash
.venv/bin/uvicorn --app-dir examples bridge_http:reports --host 127.0.0.1 --port 8091
```

Once the server is ready, return to the configured shell.

```bash
.venv/bin/python -I examples/bridge_tasks.py
```

```text
Created MCP task <task-id>
Completed: Report for 2026-11
```

The report takes about ten seconds. Expect one POST in the report
server's log. Stop that server with Ctrl+C when finished.

[bridge_tasks.py](https://github.com/Relayna/relayna-sdk/blob/main/examples/bridge_tasks.py)
uses an in-process HTTP client for `/mcp` and a real queued worker for
the report. The client discovers the Tasks extension, lists the tool,
calls it with `{"month":"2026-11"}` and saves the task ID. It polls
`tasks/get` at the advertised interval and checks `isError` before
printing the text. Only the mapped `summary` leaves the adapter.

For a deployed agent, serve the ASGI app behind authentication, resolve
a stable tenant and user on each call, and retain the shared owner store.
See [MCP Tasks](bridge.md#serve-a-bridge-tool-through-mcp-tasks) for
capabilities, cancellation and expiry. If your **upstream speaks MCP**,
use the [MCPBridge example](bridge.md#run-the-mcp-demo) instead.

## Troubleshooting and cleanup

- **Missing module or wrong SDK version.** Run the version check above
  in the same checkout. Run the native installer again after a fresh
  sync if using Spooltail.
- **Connection refused.** Verify the chosen broker has started, Redis
  returns `PONG` and the export commands ran in the client shell.
- **Unexpected result or timeout.** Give each operation its own service
  name. Check the upstream server and inspect the [failure codes](bridge.md#handle-failures)
  before resubmitting. For a write with an unknown outcome, reconcile
  the original request first.

Stop the example processes, then run only the stop commands for the
containers you created. The disposable containers and their data are
removed on stop. Close the demo shell to clear its environment.

```bash
docker stop bridge-119-rabbit      # RabbitMQ only
docker stop bridge-119-0.1.0       # Spooltail only
docker stop bridge-119-redis
```
