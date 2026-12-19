# Wrap a read-only HTTP endpoint

An agent can submit a report request, disconnect and pick up the result
later. The original server receives an ordinary GET or POST. Relayna
Bridge supplies task admission, a worker, status history and replayable
server-sent events through [the portable API](portable-api.md).

Use this checkout for the preview. The published 1.18.0 wheel predates
`relayna.bridge`. Only wrap operations that are safe to repeat. Even a
worker with retries disabled can lose its lease after the upstream has
processed a request.

## Run the report demo

Start a disposable backend using the [RabbitMQ and Redis](quickstart-rabbitmq.md)
or [Spooltail](quickstart-spooltail.md) guide. In this checkout, configure
[the portable service environment](portable-services.md#configure-one-backend).
For RabbitMQ set `RELAYNA_AMQP_URL` and `RELAYNA_REDIS_URL`. For Spooltail
set `RELAYNA_BACKEND=spooltail` and `SPOOLTAIL_TARGET`. Use the loopback
addresses of your test brokers.

From the repository root, run the setup once. For Spooltail, also run
`.venv/bin/relayna-install-spooltail` after syncing.

```bash
make sync
uv pip install uvicorn
```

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
kill "$bridge_pid"
unset BRIDGE_ACCESS_TOKEN auth
```

Stop the upstream with Ctrl+C and follow the selected guide's cleanup
steps. The demo token grants access to every task in this one service.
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
