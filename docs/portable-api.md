# Portable service HTTP API v1

This reference applies to the router returned by
[`RelaynaService.router()`](portable-services.md). Mount it under the service's
authenticated prefix. Paths below are relative to that prefix. The task
ID here is local to the service. Gateway clients continue to use a
qualified `{service}~{task_id}` and the Gateway's own task, version and
usage routes. The service never receives a backend selector from a task.

[Bridge adapters](bridge.md) expose these same routes. If you enable the
[WebSocket route](bridge.md#subscribe-over-websocket), use the same task
and event IDs for replay. [MCP Tasks](bridge.md#serve-a-bridge-tool-through-mcp-tasks)
uses a separate `/mcp` application with its own access checks.

## Discover the service

`GET /relayna/capabilities` returns the normal capabilities document.
Require both `relayna.service.v1` in `feature_flags` and a valid
`service_profile` with version `1.0`. Keep using the existing discovery
path for older services. The following is a standard service profile.

```json
{
  "version": "1.0",
  "backend": "rabbitmq_redis",
  "mode": "standard",
  "title": "Report",
  "description": "Return the supplied text.",
  "input_schema": {
    "type": "object",
    "properties": {"text": {"type": "string", "minLength": 1}},
    "required": ["text"]
  },
  "side_effects": "read_only",
  "output": "text",
  "cancellation": true
}
```

All nine profile fields are required. `backend` matches `topology_kind`
and is `rabbitmq_redis` or `spooltail`. The SDK defaults `description` to
the title, `output` to `text`, `side_effects` to `external` and
`cancellation` to false. The other output is `sources`. Only declare
`read_only` for operations safe to repeat. Require explicit authorization
before external effects. Discovery contains no connection parameters.

| Mode | Additional fields and flags |
| --- | --- |
| `standard` | Omit both `interaction` and `conversation` and their flags. The constructor descriptor has `actions: []`. |
| `interactive` | `interaction` and `relayna.interactions.v1`. At least one action. No conversation field or flag. |
| `conversational` | The interaction pair and `conversation` with `relayna.conversation.v1`. The conversation output and side effects match the profile. |

The interaction descriptor uses the profile's title, description and
input schema. Use the [closed, flat schema subset](interactive-tasks.md#advertise-a-service).
The initial schema reserves `parent_task_id`, `parent_revision` and
`parent_service` for optional lineage. Property names beginning with
`$` are reserved in initial and action schemas. Only conversational
services may declare `message` or `restore`. Render only declared actions
that the latest checkpoint permits.

Both backends list `status.latest`, `status.events` and `status.history`
in `supported_routes`. Both advertise `relayna.task_history.v1` and, if
enabled, `relayna.cancel.v1`. Spooltail additionally exposes
`GET /relayna/broker`, `spooltail.broker.v1`, `spooltail.task_history.v1`
and optionally `spooltail.cancel.v1`. The portable router exposes no raw
feedback WebSocket. The native router retains its own feature flags.

## Request and response contract

| Request | Successful response |
| --- | --- |
| `POST /tasks` | 202 with `{"task_id":"t1"}` after durable admission |
| `GET /status/{task_id}` | 200 with `{"task_id":"t1","event":{...}}` or 404 before the first event |
| `GET /history/{task_id}?after={event_id}` | 200 with `{"task_id":"t1","count":2,"events":[...]}` |
| `GET /events/{task_id}` | 200, `text/event-stream` with replay and live updates |
| `POST /tasks/{task_id}/interactions` | 202 with a durable receipt on interactive and conversational services |
| `POST /tasks/{task_id}/cancel` | 202 with `{"task_id":"t1"}` when cancellation is supported |

### Submit a task

```json
{"task_id":"t1","payload":{"text":"Hello"}}
```

Use a JSON object. Task, question and interaction IDs match
`^[A-Za-z0-9][A-Za-z0-9._~-]{0,255}$`. Required fields are `task_id`
and `payload`. Optional fields are `service` (must match), `task_type`,
`correlation_id`, `spec_version` (only `1.0`) and `created_at` (RFC 3339
with timezone). Omit priority and unknown envelope fields. Payload defaults
are hints for forms. They are never injected by the SDK. Children require
a fresh task ID. Reuse the same ID and input on an uncertain submission.
When the server generated the timestamp, omit it again on retry.

### Replay public events

Events carry `task_id`, `event_id`, `status`, `timestamp`, `meta` and
correlation data. Results can include `result.text` or service-defined
sources. Terminal statuses are `completed`, `failed` and `cancelled`.
A receipt, draft or question is never a terminal result.

History is ordered, with up to 64 events per page. Omit `after` to start.
Use the last returned `event_id` as the next exclusive cursor until the
array is empty. SSE accepts the same cursor in `Last-Event-ID`. Handle
`ready`, `status`, `gap` and `error` events and ignore keepalive comments.
Deduplicate status events by ID. On a gap reload available history before
resuming. An HTTP 410 carries `detail.earliest_event_id`, which can be null.
SSE carries `earliest_event_id` in the gap data. Status history excludes
private feedback payloads.

### Respond to a question

Send `Content-Type: application/json`. The example answers an open
approval question on a review service.

```json
{"interaction_id":"a1","action":"approve","input":{"approved":true},"question_id":"q1","expected_revision":0}
```

```json
{"task_id":"t1","interaction_id":"a1","status":"received","offset":1}
```

`interaction_id`, `action` and `input` are required. Include `question_id`
for `answer` or `approve` and `expected_revision` for conversation commands.
Omit unused fields. The request is limited to 8192 bytes. Leave room for
the broker envelope on Spooltail. Offsets are opaque journal positions.
Use the interaction ID and identical body for retries. Observe the worker's
later applied or rejected decision in `meta.interaction`. Do not publish
an approval result while waiting. Conversation snapshots and partials use
`meta.conversation`. See [worker behavior](portable-services.md#add-conversation-features).

### Cancel or retry

Send no body or `{"mode":"graceful"}`. A 202 acknowledges intent. Follow
public status for the outcome. Disabled endpoints are absent (404).
An authorization denial returns 403. Missing tasks on control requests
return 404. Conflicting IDs, closed admission and terminal cancellation
return 409. Invalid envelopes, commands or modes return 422. A temporary
transport failure returns 503. Retry uncertain writes with the original
ID and payload. Never infer acceptance from a lost response.
